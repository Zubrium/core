package repositories

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"

	appengine "github.com/Zubrium/core/v3/application/data"
	"github.com/Zubrium/core/v3/domain/data"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
)

var (
	ErrModuleDataNotFound  = data.ErrNotFound
	ErrModuleDataConflict  = data.ErrConflict
	ErrModuleDataInvalid   = data.ErrInvalid
	ErrModuleDataLimit     = data.ErrLimit
	moduleIDPattern        = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,63}$`)
	moduleNamespacePattern = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}(/[a-z][a-z0-9_-]{0,63})*$`)
	moduleScopePattern     = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,31}$`)
)

type ModuleDataKey = data.Key
type ModuleDataValue = data.Value
type ModuleDataRecord = data.Record
type ModuleDataMutation = data.Mutation
type ModuleDataSelector = data.ContainmentSelector

func validModuleDataKey(moduleID string, key ModuleDataKey) bool {
	return moduleIDPattern.MatchString(moduleID) && validModuleNamespace(key.Namespace) &&
		moduleScopePattern.MatchString(key.ScopeType) && validDataText(key.ScopeID, 256) &&
		validDataText(key.RecordKey, 256)
}

func validModuleNamespace(value string) bool {
	return len(value) <= 255 && moduleNamespacePattern.MatchString(value)
}

func validDataText(value string, maxBytes int) bool {
	return len(value) > 0 && len(value) <= maxBytes && utf8.ValidString(value) && !strings.ContainsRune(value, '\x00')
}

func validateModuleDataValue(value ModuleDataValue, maxPayloadBytes, maxIndexBytes int) error {
	_, err := ModuleDataValueSize(value, maxPayloadBytes, maxIndexBytes)
	return err
}

// ModuleDataValueSize validates a record and returns its normalized JSONB byte
// size. Batch callers use the same estimate as page limits so compact numeric
// exponents cannot bypass aggregate request budgets.
func ModuleDataValueSize(value ModuleDataValue, maxPayloadBytes, maxIndexBytes int) (int, error) {
	if maxPayloadBytes <= 0 || maxIndexBytes <= 0 || value.PayloadVersion <= 0 ||
		value.PayloadVersion > 1<<31-1 || len(value.Payload) == 0 || value.TTL < 0 {
		return 0, ErrModuleDataInvalid
	}
	payloadBytes, err := ValidateModuleDataJSONBObject(value.Payload, maxPayloadBytes)
	if err != nil {
		return 0, err
	}
	indexData := value.IndexData
	if len(indexData) == 0 {
		indexData = json.RawMessage(`{}`)
	}
	indexBytes, err := ValidateModuleDataJSONBObject(indexData, maxIndexBytes)
	if err != nil {
		return 0, err
	}
	return payloadBytes + indexBytes, nil
}

// ValidateModuleDataJSONBObject preserves the infrastructure API while the
// deterministic JSONB contract lives in the engine-data domain package.
func ValidateModuleDataJSONBObject(encoded []byte, maxBytes int) (int, error) {
	return appengine.ValidateJSONBObject(encoded, maxBytes)
}

func GetModuleData(ctx context.Context, pool sqldb.Pool, moduleID string, key ModuleDataKey) (ModuleDataRecord, error) {
	if pool == nil || !validModuleDataKey(moduleID, key) {
		return ModuleDataRecord{}, errors.New("invalid module data key")
	}
	var record ModuleDataRecord
	err := pool.QueryRow(ctx, `SELECT payload,payload_version,index_data,revision,expires_at,created_at,updated_at
		FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5
		AND (expires_at IS NULL OR expires_at>now())`, moduleID, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey).
		Scan(&record.Payload, &record.PayloadVersion, &record.IndexData, &record.Revision, &record.ExpiresAt, &record.CreatedAt, &record.UpdatedAt)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ModuleDataRecord{}, ErrModuleDataNotFound
	}
	return record, err
}

// GetExpiredModuleData is reserved for engine cleanup and recovery workflows.
// Normal reads must use GetModuleData so expired records remain invisible.
func GetExpiredModuleData(ctx context.Context, pool sqldb.Pool, moduleID string, key ModuleDataKey) (ModuleDataRecord, error) {
	if pool == nil || !validModuleDataKey(moduleID, key) {
		return ModuleDataRecord{}, errors.New("invalid module data key")
	}
	var record ModuleDataRecord
	err := pool.QueryRow(ctx, `SELECT payload,payload_version,index_data,revision,expires_at,created_at,updated_at
		FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5
		AND expires_at IS NOT NULL AND expires_at<=now()`, moduleID, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey).
		Scan(&record.Payload, &record.PayloadVersion, &record.IndexData, &record.Revision, &record.ExpiresAt, &record.CreatedAt, &record.UpdatedAt)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ModuleDataRecord{}, ErrModuleDataNotFound
	}
	return record, err
}

func PutModuleData(ctx context.Context, pool sqldb.Pool, moduleID string, key ModuleDataKey, value ModuleDataValue, expectedRevision int64, maxPayloadBytes, maxIndexBytes int) (ModuleDataRecord, error) {
	if pool == nil || !validModuleDataKey(moduleID, key) || expectedRevision < 0 {
		return ModuleDataRecord{}, errors.New("invalid module data write")
	}
	if err := validateModuleDataValue(value, maxPayloadBytes, maxIndexBytes); err != nil {
		return ModuleDataRecord{}, err
	}
	if len(value.IndexData) == 0 {
		value.IndexData = json.RawMessage(`{}`)
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return ModuleDataRecord{}, fmt.Errorf("begin module data: %w", err)
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	record, err := putModuleData(ctx, tx, moduleID, key, value, expectedRevision)
	if err != nil {
		return ModuleDataRecord{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return ModuleDataRecord{}, fmt.Errorf("%w: %w", data.ErrOutcomeUnknown, err)
	}
	return record, nil
}

func putModuleData(ctx context.Context, db sqldb.Tx, moduleID string, key ModuleDataKey, value ModuleDataValue, expectedRevision int64) (ModuleDataRecord, error) {
	var written ModuleDataRecord
	revision, err := db.NextModuleDataRevision(ctx)
	if err != nil {
		return ModuleDataRecord{}, err
	}
	// PostgreSQL can return the written row directly. Other dialects use the
	// same transaction to read it after the write.
	write := func(query string, args ...any) (int64, error) {
		if !db.SupportsModuleDataReturning() {
			tag, err := db.Exec(ctx, query, args...)
			if err != nil {
				return 0, err
			}
			return tag.RowsAffected(), nil
		}
		err := db.QueryRow(ctx, query+` RETURNING payload,payload_version,index_data,revision,expires_at,created_at,updated_at`, args...).
			Scan(&written.Payload, &written.PayloadVersion, &written.IndexData, &written.Revision, &written.ExpiresAt, &written.CreatedAt, &written.UpdatedAt)
		if errors.Is(err, sqldb.ErrNoRows) {
			return 0, nil
		}
		if err != nil {
			return 0, err
		}
		return 1, nil
	}
	var affected int64
	if expectedRevision == 0 {
		affected, err = write(`INSERT INTO data.records(engine_id,namespace,scope_type,scope_id,record_key,payload,payload_version,index_data,revision,expires_at)
			VALUES($1,$2,$3,$4,$5,$6::jsonb,$7,$8::jsonb,$10,
				CASE WHEN $9::bigint=0 THEN NULL ELSE now()+make_interval(secs => $9::double precision/1000000000.0) END)
			ON CONFLICT(engine_id,namespace,scope_type,scope_id,record_key) DO NOTHING`, moduleID, key.Namespace, key.ScopeType,
			key.ScopeID, key.RecordKey, []byte(value.Payload), value.PayloadVersion, []byte(value.IndexData), int64(value.TTL), revision)
		if err != nil {
			return ModuleDataRecord{}, fmt.Errorf("insert module data: %w", err)
		}
		if affected == 0 {
			affected, err = write(`UPDATE data.records SET payload=$6::jsonb,payload_version=$7,index_data=$8::jsonb,
				revision=$10,expires_at=CASE WHEN $9::bigint=0 THEN NULL
				ELSE now()+make_interval(secs => $9::double precision/1000000000.0) END,updated_at=now(),created_at=now()
				WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5
				AND expires_at IS NOT NULL AND expires_at<=now()`, moduleID, key.Namespace, key.ScopeType,
				key.ScopeID, key.RecordKey, []byte(value.Payload), value.PayloadVersion, []byte(value.IndexData), int64(value.TTL), revision)
		}
	} else {
		affected, err = write(`UPDATE data.records SET payload=$6::jsonb,payload_version=$7,index_data=$8::jsonb,
			revision=$11,expires_at=CASE WHEN $9::bigint=0 THEN NULL
				ELSE now()+make_interval(secs => $9::double precision/1000000000.0) END,updated_at=now()
			WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5 AND revision=$10
				AND (expires_at IS NULL OR expires_at>now())`, moduleID, key.Namespace, key.ScopeType,
			key.ScopeID, key.RecordKey, []byte(value.Payload), value.PayloadVersion, []byte(value.IndexData), int64(value.TTL), expectedRevision, revision)
	}
	if err != nil {
		return ModuleDataRecord{}, fmt.Errorf("write module data: %w", err)
	}
	if affected != 1 {
		return ModuleDataRecord{}, ErrModuleDataConflict
	}
	if db.SupportsModuleDataReturning() {
		return written, nil
	}
	err = db.QueryRow(ctx, `SELECT payload,payload_version,index_data,revision,expires_at,created_at,updated_at
		FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5`,
		moduleID, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey).
		Scan(&written.Payload, &written.PayloadVersion, &written.IndexData, &written.Revision, &written.ExpiresAt, &written.CreatedAt, &written.UpdatedAt)
	return written, err
}

func DeleteModuleData(ctx context.Context, pool sqldb.Pool, moduleID string, key ModuleDataKey, expectedRevision int64) error {
	if pool == nil || !validModuleDataKey(moduleID, key) || expectedRevision <= 0 {
		return errors.New("invalid module data delete")
	}
	tag, err := pool.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5 AND revision=$6`,
		moduleID, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey, expectedRevision)
	if err != nil {
		if sqldb.IsDisconnect(err) {
			return fmt.Errorf("%w: %w", data.ErrOutcomeUnknown, err)
		}
		return err
	}
	if tag.RowsAffected() == 1 {
		return nil
	}
	var exists bool
	if err := pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5)`,
		moduleID, key.Namespace, key.ScopeType, key.ScopeID, key.RecordKey).Scan(&exists); err != nil {
		return err
	}
	if !exists {
		return ErrModuleDataNotFound
	}
	return ErrModuleDataConflict
}

func BatchModuleData(ctx context.Context, pool sqldb.Pool, moduleID string, mutations []ModuleDataMutation, maxBatch, maxBatchBytes, maxPayloadBytes, maxIndexBytes int) error {
	if pool == nil || !moduleIDPattern.MatchString(moduleID) || len(mutations) == 0 || maxBatch <= 0 || maxBatchBytes <= 0 || maxPayloadBytes <= 0 || maxIndexBytes <= 0 {
		return errors.New("invalid module data batch")
	}
	if len(mutations) > maxBatch {
		return ErrModuleDataLimit
	}
	if err := validateModuleDataBatchKeys(moduleID, mutations); err != nil {
		return err
	}
	if err := validateModuleDataBatchSize(mutations, maxBatch, maxBatchBytes, maxPayloadBytes, maxIndexBytes); err != nil {
		return err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	for _, mutation := range mutations {
		if mutation.Value == nil {
			tag, err := tx.Exec(ctx, `DELETE FROM data.records WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key=$5 AND revision=$6`,
				moduleID, mutation.Key.Namespace, mutation.Key.ScopeType, mutation.Key.ScopeID, mutation.Key.RecordKey, mutation.ExpectedRevision)
			if err != nil {
				return err
			}
			if tag.RowsAffected() != 1 {
				return ErrModuleDataConflict
			}
			continue
		}
		value := *mutation.Value
		if len(value.IndexData) == 0 {
			value.IndexData = json.RawMessage(`{}`)
		}
		expected, ok := mutation.ExpectedRevision.Persistent()
		if !ok {
			return ErrModuleDataInvalid
		}
		if _, err := putModuleData(ctx, tx, moduleID, mutation.Key, value, expected); err != nil {
			return fmt.Errorf("module data batch CAS: %w", err)
		}
	}
	return commitModuleData(ctx, tx)
}

func commitModuleData(ctx context.Context, tx sqldb.Tx) error {
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("%w: %w", data.ErrOutcomeUnknown, err)
	}
	return nil
}

func validateModuleDataBatchKeys(moduleID string, mutations []ModuleDataMutation) error {
	if len(mutations) == 0 {
		return errors.New("invalid module data batch")
	}
	first := mutations[0].Key
	seen := make(map[ModuleDataKey]struct{}, len(mutations))
	for _, mutation := range mutations {
		key := mutation.Key
		if !validModuleDataKey(moduleID, key) || !mutation.ExpectedRevision.Valid() || key.Namespace != first.Namespace {
			return errors.New("module data batch must use one valid namespace")
		}
		if _, exists := seen[key]; exists {
			return errors.New("module data batch contains duplicate scoped keys")
		}
		seen[key] = struct{}{}
		if mutation.Value == nil && mutation.ExpectedRevision == "" {
			return errors.New("module data delete requires an expected revision")
		}
	}
	return nil
}

func validateModuleDataBatchSize(mutations []ModuleDataMutation, maxBatch, maxBatchBytes, maxPayloadBytes, maxIndexBytes int) error {
	if maxBatch <= 0 || maxBatchBytes <= 0 || maxPayloadBytes <= 0 || maxIndexBytes <= 0 {
		return ErrModuleDataInvalid
	}
	if len(mutations) > maxBatch {
		return ErrModuleDataLimit
	}
	var total int64
	for _, mutation := range mutations {
		if mutation.Value == nil {
			continue
		}
		valueBytes, err := ModuleDataValueSize(*mutation.Value, maxPayloadBytes, maxIndexBytes)
		if err != nil {
			return err
		}
		if int64(valueBytes) > int64(maxBatchBytes)-total {
			return ErrModuleDataLimit
		}
		total += int64(valueBytes)
	}
	return nil
}

func ListModuleData(ctx context.Context, pool sqldb.Pool, moduleID, namespace, scopeType, scopeID, after string, selectors []ModuleDataSelector, limit int) ([]ModuleDataKey, []ModuleDataRecord, string, error) {
	return listModuleData(ctx, pool, moduleID, namespace, scopeType, scopeID, after, selectors, limit, false)
}

func ListExpiredModuleData(ctx context.Context, pool sqldb.Pool, moduleID, namespace, scopeType, scopeID, after string, limit int) ([]ModuleDataKey, []ModuleDataRecord, string, error) {
	return listModuleData(ctx, pool, moduleID, namespace, scopeType, scopeID, after, nil, limit, true)
}

func listModuleData(ctx context.Context, pool sqldb.Pool, moduleID, namespace, scopeType, scopeID, after string, selectors []ModuleDataSelector, limit int, expiredOnly bool) ([]ModuleDataKey, []ModuleDataRecord, string, error) {
	key := ModuleDataKey{Namespace: namespace, ScopeType: scopeType, ScopeID: scopeID, RecordKey: "_"}
	if pool == nil || !validModuleDataKey(moduleID, key) || (after != "" && !validDataText(after, 256)) || limit < 1 || limit > 1000 {
		return nil, nil, "", errors.New("invalid module data list")
	}
	query := `SELECT record_key,payload,payload_version,index_data,revision,expires_at,created_at,updated_at FROM data.records
		WHERE engine_id=$1 AND namespace=$2 AND scope_type=$3 AND scope_id=$4 AND record_key COLLATE "C">$5`
	args := []any{moduleID, namespace, scopeType, scopeID, after}
	if expiredOnly {
		query += ` AND expires_at IS NOT NULL AND expires_at<=now()`
	} else {
		query += ` AND (expires_at IS NULL OR expires_at>now())`
		for _, selector := range selectors {
			if len(selector.Alternatives) == 0 {
				return nil, nil, "", errors.New("empty module data selector")
			}
			query += ` AND (`
			for i, alternative := range selector.Alternatives {
				if !json.Valid(alternative) {
					return nil, nil, "", errors.New("invalid module data selector")
				}
				if i > 0 {
					query += ` OR `
				}
				args = append(args, string(alternative))
				query += fmt.Sprintf(`index_data @> $%d::jsonb`, len(args))
			}
			query += `)`
		}
	}
	args = append(args, limit+1)
	query += fmt.Sprintf(` ORDER BY record_key COLLATE "C" ASC LIMIT $%d`, len(args))
	rows, err := pool.Query(ctx, query, args...)
	if err != nil {
		return nil, nil, "", err
	}
	defer rows.Close()
	keys := make([]ModuleDataKey, 0, limit+1)
	records := make([]ModuleDataRecord, 0, limit+1)
	for rows.Next() {
		var itemKey ModuleDataKey
		itemKey.Namespace, itemKey.ScopeType, itemKey.ScopeID = namespace, scopeType, scopeID
		var record ModuleDataRecord
		if err := rows.Scan(&itemKey.RecordKey, &record.Payload, &record.PayloadVersion, &record.IndexData, &record.Revision,
			&record.ExpiresAt, &record.CreatedAt, &record.UpdatedAt); err != nil {
			return nil, nil, "", err
		}
		keys, records = append(keys, itemKey), append(records, record)
	}
	if err := rows.Err(); err != nil {
		return nil, nil, "", err
	}
	if len(keys) > limit {
		keys, records = keys[:limit], records[:limit]
		return keys, records, keys[len(keys)-1].RecordKey, nil
	}
	return keys, records, "", nil
}
