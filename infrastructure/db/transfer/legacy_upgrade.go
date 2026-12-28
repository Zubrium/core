package transfer

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"

	"github.com/Zubrium/core/v3/domain/storage"
	"gorm.io/gorm"
)

var legacyTargetID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$`)

// LegacyObjectPreparer copies and verifies an object in the explicitly selected
// destination store, returning its v3 block manifest. It must never modify the
// source. Staged objects are verified as well, but do not get file manifests.
type LegacyObjectPreparer func(context.Context, storage.ObjectMetadata) (storage.BlockManifest, error)

// UpgradeLegacyDatabase copies a sealed v2.0.1 database into an empty v3
// installation. A durable quarantine marker prevents startup until database and
// object verification have completed. A failed run leaves the destination
// quarantined and never changes the source.
func UpgradeLegacyDatabase(ctx context.Context, source, destination OfflineEndpoint, targetIDs []string, prepare LegacyObjectPreparer, dryRun, offlineConfirmed bool) (LegacyPlan, error) {
	plan := LegacyPlan{Format: legacyFormat, Dialect: source.Type, Tables: []TransferTableResult{}}
	if ctx == nil || !offlineConfirmed || len(targetIDs) == 0 || len(targetIDs) > 256 || prepare == nil {
		return plan, errors.New("explicit offline confirmation, target ID and object preparer are required")
	}
	seen := map[string]bool{}
	for _, id := range targetIDs {
		if !legacyTargetID.MatchString(id) || seen[id] {
			return plan, errors.New("invalid or duplicate replica target ID")
		}
		seen[id] = true
	}
	src, err := openOffline(ctx, source, true)
	if err != nil {
		return plan, err
	}
	defer src.close()
	dst, err := openOffline(ctx, destination, false)
	if err != nil {
		return plan, err
	}
	defer dst.close()
	st := src.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable, ReadOnly: true})
	if st.Error != nil {
		return plan, errors.New("start legacy snapshot failed")
	}
	defer st.Rollback()
	if err = verifyLegacy(ctx, st, source.Type); err != nil {
		return plan, err
	}
	if err = verifyNoLiveInstances(st, source.Type); err != nil {
		return plan, err
	}
	if err = verifyCurrentBaseline(dst.orm.WithContext(ctx), destination.Type); err != nil {
		return plan, err
	}
	if err = verifyOfflineDestinationSeal(ctx, dst.sql, destination.Type); err != nil {
		return plan, err
	}
	if err = verifyEmptyTarget(dst.orm.WithContext(ctx), destination.Type); err != nil {
		return plan, err
	}
	if err = verifyNoLiveInstances(dst.orm.WithContext(ctx), destination.Type); err != nil {
		return plan, errors.New("destination has active coordinator leases")
	}
	// A v2 workflow may refer to operation contracts that do not exist in v3.
	// Do not activate it under a new coordinator fingerprint without an explicit
	// contract migration. Completed workflows and their idempotency records copy
	// unchanged.
	var pending int64
	if err = st.Raw("SELECT count(*) FROM " + transferName("coordination.workflows", source.Type) + " WHERE state IN ('queued','running')").Scan(&pending).Error; err != nil || pending != 0 {
		return plan, errors.New("reconcile active legacy workflows before upgrade; v3 operation contract mapping is required")
	}
	plan.RevisionHighWater, err = transferHighWater(st, source.Type)
	if err != nil {
		return plan, err
	}
	var maxRevision int64
	if err = st.Raw("SELECT COALESCE(MAX(revision),0) FROM " + transferName("data.records", source.Type)).Scan(&maxRevision).Error; err != nil || maxRevision > plan.RevisionHighWater {
		return plan, errors.New("legacy revision allocator is behind stored records")
	}
	// Pending/deleting/failed objects require the old storage recovery protocol.
	// Refuse to activate an installation with unverifiable object state.
	for _, name := range []string{"files.objects", "uploads.staged"} {
		var count int64
		if err = st.Raw("SELECT count(*) FROM " + transferName(name, source.Type) + " WHERE state<>'ready'").Scan(&count).Error; err != nil || count != 0 {
			return plan, errors.New("reconcile non-ready legacy objects before upgrade")
		}
	}
	if dryRun {
		for _, table := range legacyTables {
			r, e := transferRows(st, nil, table, source.Type, source.Type)
			if e != nil {
				return plan, fmt.Errorf("read legacy table %s failed", table.name)
			}
			plan.Tables = append(plan.Tables, r)
		}
		if err := prepareLegacyObjects(ctx, st, nil, source.Type, destination.Type, targetIDs, prepare); err != nil {
			return plan, errors.New("legacy object verification failed")
		}
		return plan, nil
	}
	marker := transferName("coordination.transfer_state", destination.Type)
	if err = dst.orm.WithContext(ctx).Exec("INSERT INTO " + marker + " (singleton) VALUES (true)").Error; err != nil {
		return plan, errors.New("create destination quarantine marker failed")
	}
	dt := dst.orm.WithContext(ctx).Begin(&sql.TxOptions{Isolation: sql.LevelSerializable})
	if dt.Error != nil {
		return plan, errors.New("start destination transaction failed; destination quarantined")
	}
	defer dt.Rollback()
	for _, table := range legacyTables {
		r, e := transferRows(st, dt, table, source.Type, destination.Type)
		if e != nil {
			return plan, fmt.Errorf("copy legacy table %s failed; destination quarantined", table.name)
		}
		plan.Tables = append(plan.Tables, r)
	}
	if err = restoreTaskParents(st, dt, source.Type, destination.Type); err != nil {
		return plan, errors.New("restore task links failed; destination quarantined")
	}
	if err = setTransferHighWater(dt, destination.Type, plan.RevisionHighWater); err != nil {
		return plan, errors.New("restore revision allocator failed; destination quarantined")
	}
	for i, table := range legacyTables {
		r, e := transferRows(dt, nil, table, destination.Type, destination.Type)
		if e != nil || r.Rows != plan.Tables[i].Rows || r.Checksum != plan.Tables[i].Checksum {
			return plan, fmt.Errorf("verify legacy table %s failed; destination quarantined", table.name)
		}
	}
	if err = prepareLegacyObjects(ctx, st, dt, source.Type, destination.Type, targetIDs, prepare); err != nil {
		return plan, errors.New("legacy object verification failed; destination quarantined")
	}
	if destination.Type == "sqlite" {
		var count int64
		if err = dt.Raw("SELECT count(*) FROM pragma_foreign_key_check").Scan(&count).Error; err != nil || count != 0 {
			return plan, errors.New("foreign key verification failed; destination quarantined")
		}
	}
	if err = dt.Commit().Error; err != nil {
		return plan, errors.New("destination commit uncertain; destination quarantined")
	}
	if err = dst.orm.WithContext(ctx).Exec("DELETE FROM " + marker + " WHERE singleton=true").Error; err != nil {
		return plan, errors.New("destination activation failed; inspect quarantine marker")
	}
	return plan, nil
}

func prepareLegacyObjects(ctx context.Context, src, dst *gorm.DB, from, to string, targets []string, prepare LegacyObjectPreparer) error {
	for _, table := range []string{"files.objects", "uploads.staged"} {
		contentType := "content_type"
		if table == "uploads.staged" {
			contentType = "'application/octet-stream'"
		}
		rows, err := src.Raw("SELECT id,object_key,size_bytes,sha256," + contentType + " FROM " + transferName(table, from)).Rows()
		if err != nil {
			return err
		}
		err = upgradeObjects(ctx, rows, dst, to, table, targets, prepare)
		_ = rows.Close()
		if err != nil {
			return err
		}
	}
	return nil
}

func upgradeObjects(ctx context.Context, rows *sql.Rows, dst *gorm.DB, dialect, table string, targets []string, prepare LegacyObjectPreparer) error {
	for rows.Next() {
		var id string
		var m storage.ObjectMetadata
		if err := rows.Scan(&id, &m.Key, &m.Size, &m.SHA256, &m.ContentType); err != nil {
			return err
		}
		manifest, err := prepare(ctx, m)
		if err != nil {
			return err
		}
		if !manifest.Valid() || manifest.Size != m.Size || string(manifest.SHA256[:]) != string(m.SHA256) {
			return errors.New("invalid object manifest")
		}
		if table == "uploads.staged" || dst == nil {
			continue
		}
		hashes := make([]byte, 0, len(manifest.Blocks)*32)
		for _, h := range manifest.Blocks {
			hashes = append(hashes, h[:]...)
		}
		idParam := "?"
		if dialect == "postgres" {
			idParam = "?::uuid"
		}
		if err = dst.Exec("INSERT INTO "+transferName("files.block_manifests", dialect)+" (object_id,block_bytes,hashes) VALUES ("+idParam+",?,?)", id, manifest.BlockBytes, hashes).Error; err != nil {
			return err
		}
		for _, target := range targets {
			if err = dst.Exec("INSERT INTO "+transferName("files.replica_targets", dialect)+" (object_id,target_id,confirmed,generation) VALUES ("+idParam+",?,true,1)", id, target).Error; err != nil {
				return err
			}
		}
	}
	return rows.Err()
}
