package repositories

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/Zubrium/core/v3/domain/coordination"
	sqldb "github.com/Zubrium/core/v3/infrastructure/db"
	"github.com/google/uuid"
)

var (
	ErrCoordinatorConflict   = coordination.ErrConflict
	ErrCoordinatorLeaseLost  = coordination.ErrLeaseLost
	ErrCoordinatorConfigDiff = coordination.ErrConfigDiff
	ErrTaskMissing           = coordination.ErrTaskMissing
	ErrTaskNotOwned          = coordination.ErrTaskNotOwned
	ErrCoordinatorStale      = coordination.ErrStale
	ErrCoordinatorInvalid    = coordination.ErrInvalid
	ErrCoordinatorLimit      = coordination.ErrLimit
)

var (
	coordinatorTaskClassID = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,63}$`)
	coordinatorOperationID = regexp.MustCompile(`^[a-z][a-z0-9._/-]{0,127}$`)
	coordinatorErrorCode   = regexp.MustCompile(`^[a-z][a-z0-9._-]{0,127}$`)
	coordinatorFingerprint = regexp.MustCompile(`^[a-f0-9]{64}$`)
)

const maxCoordinatorPayloadBytes = 1 << 20
const maxCoordinatorChildrenPerTask = 256
const maxCoordinatorWorkflowRetention = 365 * 24 * time.Hour

type Task = coordination.Task
type TaskCursor = coordination.TaskCursor
type TaskSummary = coordination.TaskSummary
type TaskPage = coordination.TaskPage
type TaskOutcome = coordination.TaskOutcome
type TaskChild = coordination.TaskChild

func validCoordinatorIdentity(instanceID uuid.UUID, fingerprint string, lease time.Duration) bool {
	return instanceID != uuid.Nil && coordinatorFingerprint.MatchString(fingerprint) && lease >= time.Second && lease <= time.Hour
}

// RegisterCoordinatorInstance locks the database-wide runtime row. A new
// fingerprint is accepted only after every old replica lease has expired.
func RegisterCoordinatorInstance(ctx context.Context, pool sqldb.Pool, instanceID uuid.UUID, fingerprint string, lease, retention time.Duration) (int64, error) {
	if ctx == nil || pool == nil || !validCoordinatorIdentity(instanceID, fingerprint, lease) || retention <= 0 || retention > maxCoordinatorWorkflowRetention {
		return 0, ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if _, err := tx.Exec(ctx, `INSERT INTO coordination.runtime(singleton,fingerprint,epoch)
		VALUES(true,$1,1) ON CONFLICT(singleton) DO NOTHING`, fingerprint); err != nil {
		return 0, err
	}
	var current string
	var epoch int64
	if err := tx.QueryRow(ctx, `SELECT fingerprint,epoch FROM coordination.runtime WHERE singleton=true FOR UPDATE`).Scan(&current, &epoch); err != nil {
		return 0, err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM coordination.instances WHERE lease_until<=clock_timestamp()`); err != nil {
		return 0, err
	}
	var active bool
	if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coordination.instances WHERE lease_until>clock_timestamp())`).Scan(&active); err != nil {
		return 0, err
	}
	if current != fingerprint {
		if active {
			return 0, ErrCoordinatorConfigDiff
		}
		var pending bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coordination.workflows WHERE state IN ('queued','running'))`).Scan(&pending); err != nil {
			return 0, err
		}
		// A new contract cannot safely execute or discard old durable work.
		if pending {
			return 0, ErrCoordinatorConfigDiff
		}
		epoch++
		if _, err := tx.Exec(ctx, `UPDATE coordination.runtime SET fingerprint=$1,epoch=$2 WHERE singleton=true`, fingerprint, epoch); err != nil {
			return 0, err
		}
	}
	command, err := tx.Exec(ctx, `INSERT INTO coordination.instances(instance_id,config_epoch,lease_until)
		VALUES($1,$2,clock_timestamp()+($3::bigint*interval '1 microsecond')) ON CONFLICT(instance_id) DO NOTHING`,
		instanceID, epoch, lease.Microseconds())
	if err != nil {
		return 0, err
	}
	if command.RowsAffected() != 1 {
		return 0, ErrCoordinatorConflict
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return epoch, nil
}

func RenewCoordinatorInstance(ctx context.Context, pool sqldb.Pool, instanceID uuid.UUID, epoch int64, lease time.Duration) error {
	if ctx == nil || pool == nil || instanceID == uuid.Nil || epoch <= 0 || lease < time.Second || lease > time.Hour {
		return ErrCoordinatorInvalid
	}
	command, err := pool.Exec(ctx, `UPDATE coordination.instances SET lease_until=clock_timestamp()+($3::bigint*interval '1 microsecond')
		WHERE instance_id=$1 AND config_epoch=$2 AND lease_until>clock_timestamp()
		AND EXISTS(SELECT 1 FROM coordination.runtime WHERE singleton=true AND epoch=$2)`, instanceID, epoch, lease.Microseconds())
	if err != nil {
		return err
	}
	if command.RowsAffected() != 1 {
		return ErrCoordinatorLeaseLost
	}
	return nil
}

func ReleaseCoordinatorInstance(ctx context.Context, pool sqldb.Pool, instanceID uuid.UUID, epoch int64) error {
	if ctx == nil || pool == nil || instanceID == uuid.Nil || epoch <= 0 {
		return ErrCoordinatorInvalid
	}
	_, err := pool.Exec(ctx, `DELETE FROM coordination.instances WHERE instance_id=$1 AND config_epoch=$2`, instanceID, epoch)
	return err
}

func lockAdmission(ctx context.Context, tx sqldb.Tx, class string) error {
	_, err := tx.Exec(ctx, `INSERT INTO coordination.admission_locks(class_id) VALUES($1)
		ON CONFLICT(class_id) DO UPDATE SET class_id=excluded.class_id`, class)
	return err
}

func StartCoordinatorWorkflow(ctx context.Context, pool sqldb.Pool, request coordination.WorkflowRequest) (coordination.Workflow, bool, error) {
	root := request.Root
	var inputHash [sha256.Size]byte
	if root.Operation != nil {
		inputHash = coordination.WorkflowFreshnessHash(root.Operation.ID, root.Operation.Version, root.Payload, root.AvailableAt, request.FreshnessKey, request.FreshnessVersion)
	}
	if ctx == nil || pool == nil || request.ID == uuid.Nil || request.Owner == uuid.Nil || request.ConfigEpoch <= 0 ||
		!coordinatorTaskClassID.MatchString(request.OwnerClassID) || !validCoordinatorIdempotencyKey(request.IdempotencyKey) ||
		(request.Admission.Freshness.Mode == coordination.Deduplicate && request.IdempotencyKey != coordination.DeduplicatedRequestKey(inputHash)) ||
		len(request.InputHash) != sha256.Size || !equalBytes(request.InputHash, inputHash[:]) || root.ID == uuid.Nil ||
		root.Kind != coordination.TaskKindOperation || root.Operation == nil || root.Operation.ClassID != request.OwnerClassID ||
		!coordinatorOperationID.MatchString(root.Operation.ID) || root.Operation.Version < 1 || root.Operation.Version > 1<<16 ||
		root.MaxAttempts < 1 || root.MaxAttempts > 100 || !validCoordinatorJSON(root.Payload) || !coordination.ValidScheduleTime(root.AvailableAt) ||
		request.Retention <= 0 || request.Retention > maxCoordinatorWorkflowRetention || !request.Admission.Valid(root.AvailableAt) || !coordination.ValidFreshnessRequest(request.Admission.Freshness, request.FreshnessKey, request.FreshnessVersion) ||
		(root.WorkflowID != uuid.Nil && root.WorkflowID != request.ID) || root.ParentTaskID != uuid.Nil || root.EmissionKey != "" ||
		len(root.DependsOn) > 0 || len(root.DependsOnEmissions) > 0 {
		return coordination.Workflow{}, false, ErrCoordinatorInvalid
	}
	keyHash := sha256.Sum256([]byte(request.OwnerClassID + "\x00" + request.IdempotencyKey))
	idempotencyKey := hex.EncodeToString(keyHash[:])
	// An existing receipt is immutable. Read it with the instance fence in the
	// same statement, without taking SQLite's writer lease for a replay.
	existing, err := scanWorkflow(pool.QueryRow(ctx, `SELECT workflow_id,owner_class_id,state,root_task_id,result,input_hash,created_at,updated_at
		FROM coordination.workflows WHERE owner_class_id=$1 AND idempotency_key=$2 AND EXISTS(
		SELECT 1 FROM coordination.instances i JOIN coordination.runtime r ON r.singleton=true AND r.epoch=i.config_epoch
		WHERE i.instance_id=$3 AND i.config_epoch=$4 AND i.lease_until>clock_timestamp())`,
		request.OwnerClassID, idempotencyKey, request.Owner, request.ConfigEpoch))
	if err == nil {
		if !equalBytes(existing.inputHash, request.InputHash) {
			return coordination.Workflow{}, false, ErrCoordinatorConflict
		}
		return existing.Workflow, false, nil
	}
	if !errors.Is(err, sqldb.ErrNoRows) {
		return coordination.Workflow{}, false, err
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return coordination.Workflow{}, false, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	// Serialize only this class, before the first consistent read. The insert
	// and update also cover a class first seen by concurrent processes.
	if err = lockAdmission(ctx, tx, request.OwnerClassID); err != nil {
		return coordination.Workflow{}, false, err
	}
	if err := verifyCoordinatorInstance(ctx, tx, request.Owner, request.ConfigEpoch); err != nil {
		return coordination.Workflow{}, false, err
	}
	workflow, err := getWorkflowByIdempotencyKey(ctx, tx, request.OwnerClassID, idempotencyKey)
	if err == nil {
		if !equalBytes(workflow.inputHash, request.InputHash) {
			return coordination.Workflow{}, false, ErrCoordinatorConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return coordination.Workflow{}, false, err
		}
		return workflow.Workflow, false, nil
	}
	if !errors.Is(err, sqldb.ErrNoRows) {
		return coordination.Workflow{}, false, err
	}
	if request.Admission.Mode == coordination.RequireExecutor {
		var available bool
		if err = tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coordination.instances WHERE config_epoch=$1 AND lease_until>clock_timestamp() AND executor_classes LIKE $2)`, request.ConfigEpoch, "%,"+request.OwnerClassID+",%").Scan(&available); err != nil {
			return coordination.Workflow{}, false, err
		}
		if !available {
			return coordination.Workflow{}, false, coordination.ErrExecutorUnavailable
		}
	}
	if request.Admission.Freshness.Mode == coordination.LatestOnly {
		if err = supersedePendingWorkflows(ctx, tx, request); err != nil {
			return coordination.Workflow{}, false, err
		}
	}
	if request.Admission.Freshness.Mode == coordination.ExpireAfter {
		if err = expirePendingWorkflows(ctx, tx, []string{request.OwnerClassID}, request.Retention); err != nil {
			return coordination.Workflow{}, false, err
		}
	}
	var pending int
	if err = tx.QueryRow(ctx, `SELECT count(*) FROM coordination.workflows WHERE owner_class_id=$1 AND state IN ('queued','running')`, request.OwnerClassID).Scan(&pending); err != nil {
		return coordination.Workflow{}, false, err
	}
	if pending >= request.Admission.MaxPending {
		return coordination.Workflow{}, false, coordination.ErrLimit
	}
	inserted, err := tx.Exec(ctx, `INSERT INTO coordination.workflows(workflow_id,root_task_id,owner_class_id,idempotency_key,
		input_hash,config_epoch,state) VALUES($1,$2,$3,$4,$5,$6,'queued')
		ON CONFLICT(owner_class_id,idempotency_key) DO NOTHING`, request.ID, root.ID,
		request.OwnerClassID, idempotencyKey, request.InputHash, request.ConfigEpoch)
	if err != nil {
		return coordination.Workflow{}, false, err
	}
	if inserted.RowsAffected() == 0 {
		workflow, err = getWorkflowByIdempotencyKey(ctx, tx, request.OwnerClassID, idempotencyKey)
		if err != nil {
			return coordination.Workflow{}, false, err
		}
		if !equalBytes(workflow.inputHash, request.InputHash) {
			return coordination.Workflow{}, false, ErrCoordinatorConflict
		}
		if err := tx.Commit(ctx); err != nil {
			return coordination.Workflow{}, false, err
		}
		return workflow.Workflow, false, nil
	}
	if request.OwnerClassID == coordination.PartitionTaskClass {
		if err = admitPartition(ctx, tx, request); err != nil {
			return coordination.Workflow{}, false, err
		}
	}
	if request.Admission.Freshness.Mode == coordination.LatestOnly {
		keyHash := sha256.Sum256([]byte(request.FreshnessKey))
		if _, err = tx.Exec(ctx, `UPDATE coordination.workflows SET freshness_key=$2,freshness_version=$3 WHERE workflow_id=$1`, request.ID, hex.EncodeToString(keyHash[:]), request.FreshnessVersion); err != nil {
			return coordination.Workflow{}, false, err
		}
	}
	if request.Admission.Freshness.Mode == coordination.ExpireAfter {
		if root.AvailableAt.IsZero() {
			_, err = tx.Exec(ctx, `UPDATE coordination.workflows SET pending_until=clock_timestamp()+($2::bigint*interval '1 microsecond') WHERE workflow_id=$1`, request.ID, request.Admission.Freshness.MaxWait.Microseconds())
		} else {
			_, err = tx.Exec(ctx, `UPDATE coordination.workflows SET pending_until=$2 WHERE workflow_id=$1`, request.ID, root.AvailableAt.UTC().Add(request.Admission.Freshness.MaxWait))
		}
		if err != nil {
			return coordination.Workflow{}, false, err
		}
	}
	var availableAt any
	if !root.AvailableAt.IsZero() {
		availableAt = root.AvailableAt.UTC()
	}
	_, err = tx.Exec(ctx, `INSERT INTO coordination.tasks(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,
		payload,state,max_attempts,available_at,config_epoch) VALUES($1,$2,$3,$4,$5,$6,$7::jsonb,'queued',$8,
		COALESCE($9::timestamptz,clock_timestamp()),$10)`, root.ID, request.ID, root.Kind, root.Operation.ClassID, root.Operation.ID, root.Operation.Version,
		[]byte(root.Payload), root.MaxAttempts, availableAt, request.ConfigEpoch)
	if err != nil {
		return coordination.Workflow{}, false, err
	}
	result := coordination.Workflow{ID: request.ID, OwnerClassID: request.OwnerClassID, RootTaskID: root.ID, State: "queued"}
	if err := tx.QueryRow(ctx, `SELECT created_at,updated_at FROM coordination.workflows WHERE workflow_id=$1`, request.ID).
		Scan(&result.CreatedAt, &result.UpdatedAt); err != nil {
		return coordination.Workflow{}, false, err
	}
	if err := tx.Commit(ctx); err != nil {
		return coordination.Workflow{}, false, err
	}
	return result, true, nil
}

type workflowRow struct {
	Workflow  coordination.Workflow
	inputHash []byte
}

func getWorkflowByIdempotencyKey(ctx context.Context, db interface {
	QueryRow(context.Context, string, ...any) sqldb.Row
}, ownerClassID, key string) (workflowRow, error) {
	return scanWorkflow(db.QueryRow(ctx, `SELECT workflow_id,owner_class_id,state,root_task_id,result,input_hash,created_at,updated_at
		FROM coordination.workflows WHERE owner_class_id=$1 AND idempotency_key=$2`, ownerClassID, key))
}

func GetCoordinatorWorkflow(ctx context.Context, pool sqldb.Pool, ownerClassID string, instanceID uuid.UUID, epoch int64, workflowID uuid.UUID) (coordination.Workflow, error) {
	if ctx == nil || pool == nil || !coordinatorTaskClassID.MatchString(ownerClassID) || instanceID == uuid.Nil || epoch <= 0 || workflowID == uuid.Nil {
		return coordination.Workflow{}, ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return coordination.Workflow{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, instanceID, epoch); err != nil {
		return coordination.Workflow{}, err
	}
	workflow, err := scanWorkflow(tx.QueryRow(ctx, `SELECT workflow_id,owner_class_id,state,root_task_id,result,input_hash,created_at,updated_at
		FROM coordination.workflows WHERE owner_class_id=$1 AND workflow_id=$2`, ownerClassID, workflowID))
	if errors.Is(err, sqldb.ErrNoRows) {
		return coordination.Workflow{}, ErrTaskMissing
	}
	if err != nil {
		return coordination.Workflow{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return coordination.Workflow{}, err
	}
	return workflow.Workflow, nil
}

func CancelCoordinatorWorkflow(ctx context.Context, pool sqldb.Pool, ownerClassID string, instanceID uuid.UUID, epoch int64, workflowID uuid.UUID, retention time.Duration) error {
	if ctx == nil || pool == nil || !coordinatorTaskClassID.MatchString(ownerClassID) || instanceID == uuid.Nil || epoch <= 0 || workflowID == uuid.Nil ||
		retention <= 0 || retention > maxCoordinatorWorkflowRetention {
		return ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, instanceID, epoch); err != nil {
		return err
	}
	var state string
	err = tx.QueryRow(ctx, `SELECT state FROM coordination.workflows WHERE owner_class_id=$1 AND workflow_id=$2 FOR UPDATE`, ownerClassID, workflowID).Scan(&state)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ErrTaskMissing
	}
	if err != nil {
		return err
	}
	if state == "cancelled" {
		return tx.Commit(ctx)
	}
	if state != "queued" && state != "running" {
		return ErrCoordinatorConflict
	}
	if _, err := tx.Exec(ctx, `UPDATE coordination.workflows SET cancel_requested=true,state='running',updated_at=clock_timestamp()
        WHERE workflow_id=$1`, workflowID); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE coordination.tasks SET state='cancelled',lease_owner=NULL,lease_until=NULL,
        error_code='workflow_cancelled',updated_at=clock_timestamp()
        WHERE workflow_id=$1 AND NOT is_cleanup AND state IN ('queued','running')`, workflowID); err != nil {
		return err
	}
	if err := settleReadyJoinTasks(ctx, tx, workflowID, retention); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func PruneCoordinatorWorkflows(ctx context.Context, pool sqldb.Pool, limit int) (int64, error) {
	if ctx == nil || pool == nil || limit < 1 || limit > 10000 {
		return 0, ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return 0, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	rows, err := tx.Query(ctx, `SELECT workflow_id FROM coordination.workflows WHERE state IN ('succeeded','failed','cancelled')
		AND expires_at IS NOT NULL AND expires_at<=clock_timestamp()
		ORDER BY expires_at,workflow_id LIMIT $1 FOR UPDATE SKIP LOCKED`, limit)
	if err != nil {
		return 0, err
	}
	ids := make([]uuid.UUID, 0, limit)
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return 0, err
		}
		ids = append(ids, id)
	}
	if err := rows.Err(); err != nil {
		rows.Close()
		return 0, err
	}
	rows.Close()
	var deleted int64
	for _, id := range ids {
		command, err := tx.Exec(ctx, `DELETE FROM coordination.workflows WHERE workflow_id=$1
			AND state IN ('succeeded','failed','cancelled') AND expires_at IS NOT NULL AND expires_at<=clock_timestamp()`, id)
		if err != nil {
			return 0, err
		}
		deleted += command.RowsAffected()
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, err
	}
	return deleted, nil
}

func scanWorkflow(row rowScanner) (workflowRow, error) {
	var result workflowRow
	var payload []byte
	err := row.Scan(&result.Workflow.ID, &result.Workflow.OwnerClassID, &result.Workflow.State,
		&result.Workflow.RootTaskID, &payload, &result.inputHash, &result.Workflow.CreatedAt, &result.Workflow.UpdatedAt)
	if err != nil {
		return workflowRow{}, err
	}
	result.Workflow.Result = append(json.RawMessage(nil), payload...)
	return result, nil
}

// Replacement is serialized by the admission lock. A retained version acts
// as the watermark, including after completion, until workflow retention ends.
func supersedePendingWorkflows(ctx context.Context, tx sqldb.Tx, request coordination.WorkflowRequest) error {
	key := sha256.Sum256([]byte(request.FreshnessKey))
	encoded := hex.EncodeToString(key[:])
	var latest int64
	if err := tx.QueryRow(ctx, `SELECT COALESCE(MAX(freshness_version),0) FROM coordination.workflows WHERE owner_class_id=$1 AND freshness_key=$2`, request.OwnerClassID, encoded).Scan(&latest); err != nil {
		return err
	}
	if request.FreshnessVersion <= latest {
		return coordination.ErrStale
	}
	rows, err := tx.Query(ctx, `SELECT w.workflow_id FROM coordination.workflows w JOIN coordination.tasks t ON t.workflow_id=w.workflow_id AND t.task_id=w.root_task_id
 WHERE w.owner_class_id=$1 AND w.freshness_key=$2 AND w.state='queued' AND t.state='queued' AND t.attempts=0 ORDER BY w.workflow_id`, request.OwnerClassID, encoded)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		tag, err := tx.Exec(ctx, `UPDATE coordination.workflows SET state='cancelled',termination_reason='superseded',expires_at=clock_timestamp()+($2::bigint*interval '1 microsecond'),updated_at=clock_timestamp() WHERE workflow_id=$1 AND state='queued'`, id, request.Retention.Microseconds())
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			if _, err = tx.Exec(ctx, `UPDATE coordination.tasks SET state='cancelled',error_code='superseded',updated_at=clock_timestamp() WHERE workflow_id=$1 AND state='queued' AND attempts=0`, id); err != nil {
				return err
			}
		}
	}
	return nil
}

// Expiration only applies before the root is first claimed. Locking the
// workflow serializes expiration with claims and preserves running work.
func expirePendingWorkflows(ctx context.Context, tx sqldb.Tx, classes []string, retention time.Duration) error {
	rows, err := tx.Query(ctx, `SELECT w.workflow_id FROM coordination.workflows w
        JOIN coordination.tasks t ON t.workflow_id=w.workflow_id AND t.task_id=w.root_task_id
        WHERE w.owner_class_id=ANY($1::text[]) AND w.state='queued' AND t.state='queued'
        AND t.attempts=0 AND w.pending_until<=clock_timestamp()
        ORDER BY w.workflow_id LIMIT 256`, classes)
	if err != nil {
		return err
	}
	var ids []uuid.UUID
	for rows.Next() {
		var id uuid.UUID
		if err = rows.Scan(&id); err != nil {
			rows.Close()
			return err
		}
		ids = append(ids, id)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return err
	}
	for _, id := range ids {
		// The workflow update is the serialization point with a concurrent
		// claim. Avoid range locks on the candidate scan under MariaDB.
		tag, e := tx.Exec(ctx, `UPDATE coordination.workflows SET state='cancelled',termination_reason='expired',
            expires_at=clock_timestamp()+($2::bigint*interval '1 microsecond'),updated_at=clock_timestamp()
            WHERE workflow_id=$1 AND state='queued' AND pending_until<=clock_timestamp()`, id, retention.Microseconds())
		if e != nil {
			return e
		}
		if tag.RowsAffected() != 1 {
			continue
		}
		if _, e = tx.Exec(ctx, `UPDATE coordination.tasks SET state='cancelled',error_code='expired',updated_at=clock_timestamp()
            WHERE workflow_id=$1 AND state='queued' AND attempts=0`, id); e != nil {
			return e
		}
	}
	return nil
}

func ClaimTasks(ctx context.Context, pool sqldb.Pool, owner uuid.UUID, epoch int64, taskClasses []string, limit int, lease, workflowRetention time.Duration) ([]Task, error) {
	if ctx == nil || pool == nil || owner == uuid.Nil || epoch <= 0 || len(taskClasses) == 0 || len(taskClasses) > 256 || limit < 1 || limit > 256 || lease < time.Second || lease > time.Hour ||
		workflowRetention <= 0 || workflowRetention > maxCoordinatorWorkflowRetention {
		return nil, ErrCoordinatorInvalid
	}
	seenComponents := make(map[string]struct{}, len(taskClasses))
	for _, taskClass := range taskClasses {
		if taskClass == "" || len(taskClass) > 64 {
			return nil, ErrCoordinatorInvalid
		}
		if _, exists := seenComponents[taskClass]; exists {
			return nil, ErrCoordinatorInvalid
		}
		seenComponents[taskClass] = struct{}{}
	}
	// Idle polling only reads the database. The transaction below rechecks all
	// ownership and readiness predicates before changing any durable state.
	if err := verifyCoordinatorInstance(ctx, pool, owner, epoch); err != nil {
		return nil, err
	}
	var queued, expiredLease, expiredPending bool
	if err := pool.QueryRow(ctx, `SELECT
		EXISTS(SELECT 1 FROM coordination.tasks WHERE task_kind='operation' AND state='queued'
			AND task_class_id=ANY($1::text[]) AND available_at<=clock_timestamp()),
		EXISTS(SELECT 1 FROM coordination.tasks WHERE state='running' AND lease_until<=clock_timestamp()),
		EXISTS(SELECT 1 FROM coordination.workflows WHERE state='queued' AND owner_class_id=ANY($1::text[]) AND pending_until<=clock_timestamp())`, taskClasses).Scan(&queued, &expiredLease, &expiredPending); err != nil {
		return nil, err
	}
	if !queued && !expiredLease && !expiredPending {
		return []Task{}, nil
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return nil, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, owner, epoch); err != nil {
		return nil, err
	}
	// Expiry discovered after the probe is handled on the next poll. The claim
	// predicates below still reject expired pending workflows and leases.
	if expiredPending {
		if err := expirePendingWorkflows(ctx, tx, taskClasses, workflowRetention); err != nil {
			return nil, err
		}
	}
	if expiredLease {
		// Lock each affected workflow before changing its tasks. Other branches
		// remain runnable after a lease exhausts its attempts.
		affected, err := tx.Query(ctx, `SELECT w.workflow_id FROM coordination.workflows w
            WHERE w.state IN ('queued','running') AND EXISTS(SELECT 1 FROM coordination.tasks t
            WHERE t.workflow_id=w.workflow_id AND t.state='running' AND t.lease_until<=clock_timestamp())
            ORDER BY w.workflow_id FOR UPDATE OF w`)
		if err != nil {
			return nil, err
		}
		var workflows []uuid.UUID
		for affected.Next() {
			var id uuid.UUID
			if err = affected.Scan(&id); err != nil {
				_ = affected.Close()
				return nil, err
			}
			workflows = append(workflows, id)
		}
		err = affected.Err()
		_ = affected.Close()
		if err != nil {
			return nil, err
		}
		for _, id := range workflows {
			if _, err = tx.Exec(ctx, `UPDATE coordination.tasks SET
                state=CASE WHEN attempts>=max_attempts THEN 'failed' ELSE 'queued' END,
                lease_owner=NULL,lease_until=NULL,
                error_code=CASE WHEN attempts>=max_attempts THEN 'attempts_exhausted' ELSE error_code END,
                available_at=clock_timestamp(),updated_at=clock_timestamp()
                WHERE workflow_id=$1 AND state='running' AND lease_until<=clock_timestamp()`, id); err != nil {
				return nil, err
			}
			if err = settleReadyJoinTasks(ctx, tx, id, workflowRetention); err != nil {
				return nil, err
			}
		}
	}
	rows, err := tx.Query(ctx, `SELECT t.task_id FROM coordination.tasks t JOIN coordination.workflows w USING(workflow_id)
		WHERE t.task_kind='operation' AND t.task_class_id=ANY($1::text[]) AND t.state='queued' AND t.available_at<=clock_timestamp() AND t.attempts<t.max_attempts
			AND w.state IN ('queued','running') AND w.config_epoch=$2
            AND (w.state='running' OR w.pending_until IS NULL OR w.pending_until>clock_timestamp())
		AND NOT EXISTS(SELECT 1 FROM coordination.dependencies d JOIN coordination.tasks prerequisite
			ON prerequisite.workflow_id=d.workflow_id AND prerequisite.task_id=d.depends_on
			WHERE d.workflow_id=t.workflow_id AND d.task_id=t.task_id AND prerequisite.state<>'succeeded' AND (NOT t.is_cleanup OR prerequisite.state IN ('queued','running')))
		ORDER BY t.available_at,t.created_at,t.task_id LIMIT $3 FOR UPDATE OF w,t SKIP LOCKED`, taskClasses, epoch, limit)
	if err != nil {
		return nil, err
	}
	ids := make([]uuid.UUID, 0, limit)
	for rows.Next() {
		var taskID uuid.UUID
		if err := rows.Scan(&taskID); err != nil {
			rows.Close()
			return nil, err
		}
		ids = append(ids, taskID)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return nil, err
	}
	tasks := make([]Task, 0, len(ids))
	for _, taskID := range ids {
		if _, err := tx.Exec(ctx, `UPDATE coordination.workflows SET state='running',updated_at=clock_timestamp()
			WHERE state='queued' AND (pending_until IS NULL OR pending_until>clock_timestamp()) AND workflow_id=(SELECT workflow_id FROM coordination.tasks WHERE task_id=$1)`, taskID); err != nil {
			return nil, err
		}
		command, err := tx.Exec(ctx, `UPDATE coordination.tasks SET state='running',attempts=attempts+1,lease_owner=$2,
			lease_until=clock_timestamp()+($3::bigint*interval '1 microsecond'),fencing_token=fencing_token+1,
			config_epoch=$4,updated_at=clock_timestamp() WHERE task_id=$1 AND task_kind='operation' AND state='queued'
			AND available_at<=clock_timestamp() AND attempts<max_attempts AND EXISTS(
				SELECT 1 FROM coordination.workflows w WHERE w.workflow_id=coordination.tasks.workflow_id AND w.state='running' AND w.config_epoch=$4)
			AND NOT EXISTS(SELECT 1 FROM coordination.dependencies d JOIN coordination.tasks prerequisite
				ON prerequisite.workflow_id=d.workflow_id AND prerequisite.task_id=d.depends_on
				WHERE d.workflow_id=coordination.tasks.workflow_id AND d.task_id=coordination.tasks.task_id AND prerequisite.state<>'succeeded' AND (NOT coordination.tasks.is_cleanup OR prerequisite.state IN ('queued','running')))`,
			taskID, owner, lease.Microseconds(), epoch)
		if err != nil {
			return nil, err
		}
		if command.RowsAffected() != 1 {
			continue
		}
		task, err := scanTask(tx.QueryRow(ctx, `SELECT t.task_id,t.workflow_id,t.task_kind,t.task_class_id,t.operation_id,t.contract_version,COALESCE(t.emission_key,''),
			w.idempotency_key,t.payload,t.state,t.attempts,t.max_attempts,t.available_at,t.lease_owner,t.lease_until,t.fencing_token,t.config_epoch,
			t.result,COALESCE(t.error_code,''),t.created_at,t.updated_at,t.is_cleanup,t.parent_task_id FROM coordination.tasks t JOIN coordination.workflows w USING(workflow_id) WHERE t.task_id=$1`, taskID))
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	if err := tx.Commit(ctx); err != nil {
		return nil, err
	}
	return tasks, nil
}

func ExtendTaskLease(ctx context.Context, pool sqldb.Pool, taskID, owner uuid.UUID, epoch, token int64, lease time.Duration) error {
	if ctx == nil || pool == nil || taskID == uuid.Nil || owner == uuid.Nil || epoch <= 0 || token <= 0 || lease < time.Second || lease > time.Hour {
		return ErrCoordinatorInvalid
	}
	command, err := pool.Exec(ctx, `UPDATE coordination.tasks t SET lease_until=clock_timestamp()+($5::bigint*interval '1 microsecond'),
		updated_at=clock_timestamp() WHERE t.task_id=$1 AND t.lease_owner=$2 AND t.config_epoch=$3 AND t.fencing_token=$4
		AND t.state='running' AND t.lease_until>clock_timestamp() AND EXISTS(SELECT 1 FROM coordination.instances i
		JOIN coordination.runtime r ON r.singleton=true AND r.epoch=i.config_epoch
		JOIN coordination.workflows w ON w.workflow_id=t.workflow_id AND w.state='running'
		WHERE i.instance_id=$2 AND i.config_epoch=$3 AND i.lease_until>clock_timestamp())`, taskID, owner, epoch, token, lease.Microseconds())
	if err != nil {
		return err
	}
	if command.RowsAffected() != 1 {
		return ErrTaskNotOwned
	}
	return nil
}

// CompleteCoordinatorTask commits the parent result and its dynamically
// emitted children in one transaction. A stale lease cannot commit either.
func CompleteCoordinatorTask(ctx context.Context, pool sqldb.Pool, taskID, owner uuid.UUID, epoch, token int64,
	maxWorkflowTasks, maxChildren int, workflowRetention time.Duration, outcome TaskOutcome) error {
	if ctx == nil || pool == nil || taskID == uuid.Nil || owner == uuid.Nil || epoch <= 0 || token <= 0 ||
		maxWorkflowTasks < 1 || maxWorkflowTasks > 100000 || maxChildren < 0 || maxChildren > maxCoordinatorChildrenPerTask ||
		workflowRetention <= 0 || workflowRetention > maxCoordinatorWorkflowRetention || len(outcome.Children) > maxChildren ||
		(outcome.Continue && (len(outcome.Result) != 0 || len(outcome.Children) != 0)) || (!outcome.Continue && !validCoordinatorJSON(outcome.Result)) {
		return ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, owner, epoch); err != nil {
		return err
	}
	var workflowID, rootID uuid.UUID
	var cancelled bool
	var taskCount int
	err = tx.QueryRow(ctx, `SELECT t.workflow_id,w.root_task_id,w.cancel_requested,
		(SELECT count(*) FROM coordination.tasks all_tasks WHERE all_tasks.workflow_id=w.workflow_id)
		FROM coordination.tasks t JOIN coordination.workflows w USING(workflow_id)
		WHERE t.task_id=$1 AND w.state IN ('queued','running') FOR UPDATE OF w`, taskID).Scan(&workflowID, &rootID, &cancelled, &taskCount)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ErrTaskNotOwned
	}
	if err != nil {
		return err
	}
	if outcome.Continue {
		// The workflow lock serializes continuation against cancellation.
		// Only the internal partition task can request this transition.
		var class, operation sql.NullString
		var version sql.NullInt64
		var cleanup bool
		if err = tx.QueryRow(ctx, `SELECT task_class_id,operation_id,contract_version,is_cleanup FROM coordination.tasks WHERE task_id=$1`, taskID).Scan(&class, &operation, &version, &cleanup); err != nil {
			return err
		}
		if !class.Valid || class.String != coordination.PartitionTaskClass || !operation.Valid || operation.String != coordination.PartitionOperation || !version.Valid || version.Int64 != 1 || cleanup {
			return ErrCoordinatorInvalid
		}
		if cancelled {
			return ErrTaskNotOwned
		}
		tag, err := tx.Exec(ctx, `UPDATE coordination.tasks t SET state='queued',attempts=0,available_at=clock_timestamp(),
			lease_owner=NULL,lease_until=NULL,result=NULL,error_code=NULL,updated_at=clock_timestamp()
			WHERE t.task_id=$1 AND t.lease_owner=$2 AND t.config_epoch=$3 AND t.fencing_token=$4
			AND t.state='running' AND t.lease_until>clock_timestamp()
			AND EXISTS(SELECT 1 FROM coordination.instances i JOIN coordination.runtime r ON r.singleton=true AND r.epoch=i.config_epoch
			JOIN coordination.workflows w ON w.workflow_id=t.workflow_id AND w.state='running' AND NOT w.cancel_requested
			WHERE i.instance_id=$2 AND i.config_epoch=$3 AND i.lease_until>clock_timestamp())`, taskID, owner, epoch, token)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return ErrTaskNotOwned
		}
		if _, err = tx.Exec(ctx, `UPDATE coordination.workflows SET updated_at=clock_timestamp() WHERE workflow_id=$1`, workflowID); err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.tasks t SET state='succeeded',result=$5::jsonb,lease_owner=NULL,
		lease_until=NULL,error_code=NULL,updated_at=clock_timestamp() WHERE t.task_id=$1 AND t.lease_owner=$2
		AND t.config_epoch=$3 AND t.fencing_token=$4 AND t.state='running' AND t.lease_until>clock_timestamp()
		AND EXISTS(SELECT 1 FROM coordination.instances i JOIN coordination.runtime r ON r.singleton=true AND r.epoch=i.config_epoch
		JOIN coordination.workflows w ON w.workflow_id=t.workflow_id AND w.state IN ('queued','running')
		WHERE i.instance_id=$2 AND i.config_epoch=$3 AND i.lease_until>clock_timestamp())`,
		taskID, owner, epoch, token, []byte(outcome.Result))
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTaskNotOwned
	}
	if cancelled {
		for _, child := range outcome.Children {
			if !child.Cleanup {
				return ErrCoordinatorInvalid
			}
		}
	}
	if taskCount+len(outcome.Children) > maxWorkflowTasks {
		return ErrCoordinatorLimit
	}
	// The root is the only task and emits no children. The workflow lock
	// excludes concurrent graph changes, so no dependency settlement is needed.
	if taskCount == 1 && rootID == taskID && len(outcome.Children) == 0 {
		_, err = tx.Exec(ctx, `UPDATE coordination.workflows SET
			state=CASE WHEN cancel_requested THEN 'cancelled' ELSE 'succeeded' END,
			result=(SELECT result FROM coordination.tasks WHERE task_id=$2),
			expires_at=clock_timestamp()+($3::bigint*interval '1 microsecond'),updated_at=clock_timestamp()
			WHERE workflow_id=$1 AND state IN ('queued','running')`, workflowID, taskID, workflowRetention.Microseconds())
		if err != nil {
			return err
		}
		return tx.Commit(ctx)
	}
	if err := insertCoordinatorChildren(ctx, tx, workflowID, taskID, epoch, outcome.Children); err != nil {
		return err
	}
	if err := settleReadyJoinTasks(ctx, tx, workflowID, workflowRetention); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

func insertCoordinatorChildren(ctx context.Context, tx sqldb.Tx, workflowID, parentID uuid.UUID, epoch int64, children []TaskChild) error {
	if len(children) == 0 {
		return nil
	}
	ids := make([]uuid.UUID, len(children))
	keys := make(map[string]struct{}, len(children))
	newTaskIDs := make(map[uuid.UUID]struct{}, len(children))
	idsByEmission := make(map[string]uuid.UUID, len(children))
	for i, child := range children {
		if !validCoordinatorIdempotencyKey(child.EmissionKey) || !validCoordinatorJSON(child.Payload) {
			return ErrCoordinatorInvalid
		}
		switch child.Kind {
		case coordination.TaskKindOperation:
			if child.Operation == nil || !coordinatorTaskClassID.MatchString(child.Operation.ClassID) || !coordinatorOperationID.MatchString(child.Operation.ID) ||
				child.Operation.Version < 1 || child.Operation.Version > 1<<16 || child.MaxAttempts < 1 || child.MaxAttempts > 100 {
				return ErrCoordinatorInvalid
			}
		case coordination.TaskKindJoin:
			if child.Cleanup || child.Operation != nil || child.MaxAttempts != 0 || len(child.DependsOn)+len(child.DependsOnEmissions) == 0 {
				return ErrCoordinatorInvalid
			}
		default:
			return ErrCoordinatorInvalid
		}
		if _, duplicate := keys[child.EmissionKey]; duplicate {
			return ErrCoordinatorInvalid
		}
		keys[child.EmissionKey] = struct{}{}
		id, err := uuid.NewRandom()
		if err != nil {
			return err
		}
		ids[i] = id
		newTaskIDs[id] = struct{}{}
		idsByEmission[child.EmissionKey] = id
	}
	for i, child := range children {
		var availableAt any
		if child.Kind == coordination.TaskKindOperation && !child.AvailableAt.IsZero() {
			availableAt = child.AvailableAt.UTC()
		}
		var taskClass, operationID any
		var version, maxAttempts int
		if child.Kind == coordination.TaskKindOperation {
			taskClass, operationID, version, maxAttempts = child.Operation.ClassID, child.Operation.ID, child.Operation.Version, child.MaxAttempts
		} else {
			maxAttempts = 1
		}
		_, err := tx.Exec(ctx, `INSERT INTO coordination.tasks(task_id,workflow_id,task_kind,task_class_id,operation_id,contract_version,
			parent_task_id,emission_key,payload,state,max_attempts,available_at,config_epoch,is_cleanup)
			VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9::jsonb,'queued',$10,COALESCE($11::timestamptz,clock_timestamp()),$12,$13)`, ids[i], workflowID,
			child.Kind, taskClass, operationID, nullableVersion(version), parentID, child.EmissionKey, []byte(child.Payload), maxAttempts, availableAt, epoch, child.Cleanup)
		if err != nil {
			return err
		}
	}
	dependenciesByTask := make([][]uuid.UUID, len(children))
	for i, child := range children {
		dependencies := append([]uuid.UUID(nil), child.DependsOn...)
		for _, emissionKey := range child.DependsOnEmissions {
			dependencyID, exists := idsByEmission[emissionKey]
			if !exists {
				return ErrCoordinatorInvalid
			}
			dependencies = append(dependencies, dependencyID)
		}
		if len(dependencies) == 0 && child.Kind == coordination.TaskKindOperation {
			dependencies = []uuid.UUID{parentID}
		}
		if len(dependencies) == 0 || len(dependencies) > 256 {
			return ErrCoordinatorInvalid
		}
		seen := map[uuid.UUID]struct{}{}
		for _, dependency := range dependencies {
			if dependency == ids[i] {
				return ErrCoordinatorInvalid
			}
			if _, duplicate := seen[dependency]; duplicate {
				return ErrCoordinatorInvalid
			}
			seen[dependency] = struct{}{}
			if _, isNewTask := newTaskIDs[dependency]; !isNewTask {
				var exists bool
				if err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coordination.tasks WHERE workflow_id=$1 AND task_id=$2)`, workflowID, dependency).Scan(&exists); err != nil {
					return err
				}
				if !exists {
					return ErrCoordinatorInvalid
				}
			}
			dependenciesByTask[i] = append(dependenciesByTask[i], dependency)
		}
	}
	if hasTaskDependencyCycle(ids, dependenciesByTask) {
		return ErrCoordinatorInvalid
	}
	for i, dependencies := range dependenciesByTask {
		for _, dependency := range dependencies {
			if _, err := tx.Exec(ctx, `INSERT INTO coordination.dependencies(workflow_id,task_id,depends_on) VALUES($1,$2,$3)`, workflowID, ids[i], dependency); err != nil {
				return err
			}
		}
	}
	return nil
}

func nullableVersion(version int) any {
	if version == 0 {
		return nil
	}
	return version
}

func hasTaskDependencyCycle(ids []uuid.UUID, dependencies [][]uuid.UUID) bool {
	indices := make(map[uuid.UUID]int, len(ids))
	for index, id := range ids {
		indices[id] = index
	}
	state := make([]uint8, len(ids))
	var visit func(int) bool
	visit = func(index int) bool {
		if state[index] == 1 {
			return true
		}
		if state[index] == 2 {
			return false
		}
		state[index] = 1
		for _, dependency := range dependencies[index] {
			if next, exists := indices[dependency]; exists && visit(next) {
				return true
			}
		}
		state[index] = 2
		return false
	}
	for index := range ids {
		if visit(index) {
			return true
		}
	}
	return false
}

func settleReadyJoinTasks(ctx context.Context, tx sqldb.Tx, workflowID uuid.UUID, workflowRetention time.Duration) error {
	for {
		blocked, err := tx.Exec(ctx, `UPDATE coordination.tasks task SET state='cancelled',
            error_code='dependency_failed',lease_owner=NULL,lease_until=NULL,updated_at=clock_timestamp()
            WHERE task.workflow_id=$1 AND task.state='queued' AND NOT task.is_cleanup
            AND EXISTS(SELECT 1 FROM coordination.dependencies d JOIN coordination.tasks prerequisite
            ON prerequisite.workflow_id=d.workflow_id AND prerequisite.task_id=d.depends_on
            WHERE d.workflow_id=task.workflow_id AND d.task_id=task.task_id
            AND prerequisite.state IN ('failed','cancelled','skipped'))`, workflowID)
		if err != nil {
			return err
		}
		if blocked.RowsAffected() > 0 {
			continue
		}

		command, err := tx.Exec(ctx, `UPDATE coordination.tasks task SET state='succeeded',result='{}'::jsonb,
			lease_owner=NULL,lease_until=NULL,error_code=NULL,updated_at=clock_timestamp()
			WHERE task.workflow_id=$1 AND task.task_kind='join' AND task.state='queued'
			AND EXISTS(SELECT 1 FROM coordination.dependencies d WHERE d.workflow_id=task.workflow_id AND d.task_id=task.task_id)
			AND NOT EXISTS(SELECT 1 FROM coordination.dependencies d JOIN coordination.tasks prerequisite
				ON prerequisite.workflow_id=d.workflow_id AND prerequisite.task_id=d.depends_on
				WHERE d.workflow_id=task.workflow_id AND d.task_id=task.task_id AND prerequisite.state<>'succeeded')
			AND EXISTS(SELECT 1 FROM coordination.workflows workflow WHERE workflow.workflow_id=task.workflow_id
				AND workflow.state IN ('queued','running'))`, workflowID)
		if err != nil {
			return err
		}
		if command.RowsAffected() == 0 {
			break
		}
	}
	_, err := tx.Exec(ctx, `UPDATE coordination.workflows workflow SET
        state=CASE
            WHEN EXISTS(SELECT 1 FROM coordination.tasks task WHERE task.workflow_id=workflow.workflow_id AND task.is_cleanup AND task.state<>'succeeded') THEN 'failed'
            WHEN workflow.cancel_requested THEN 'cancelled'
            WHEN EXISTS(SELECT 1 FROM coordination.tasks task WHERE task.workflow_id=workflow.workflow_id AND task.state<>'succeeded') THEN 'failed'
            ELSE 'succeeded' END,
        result=(SELECT root.result FROM coordination.tasks root WHERE root.workflow_id=workflow.workflow_id AND root.task_id=workflow.root_task_id),
        expires_at=clock_timestamp()+($2::bigint*interval '1 microsecond'),updated_at=clock_timestamp()
        WHERE workflow.workflow_id=$1 AND workflow.state IN ('queued','running')
        AND NOT EXISTS(SELECT 1 FROM coordination.tasks task WHERE task.workflow_id=workflow.workflow_id AND task.state IN ('queued','running'))`, workflowID, workflowRetention.Microseconds())
	return err
}

func FailTask(ctx context.Context, pool sqldb.Pool, taskID, owner uuid.UUID, epoch, token int64,
	errorCode string, retryable bool, retryAfter, workflowRetention time.Duration) error {
	if ctx == nil || pool == nil || taskID == uuid.Nil || owner == uuid.Nil || epoch <= 0 || token <= 0 ||
		!coordinatorErrorCode.MatchString(errorCode) || retryAfter < 0 || workflowRetention <= 0 || workflowRetention > maxCoordinatorWorkflowRetention {
		return ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, owner, epoch); err != nil {
		return err
	}
	var workflowID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT w.workflow_id FROM coordination.workflows w
		JOIN coordination.tasks t USING(workflow_id)
		WHERE t.task_id=$1 AND w.state='running' FOR UPDATE OF w`, taskID).Scan(&workflowID)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ErrTaskNotOwned
	}
	if err != nil {
		return err
	}
	var retry bool
	tag, err := tx.Exec(ctx, `UPDATE coordination.tasks AS task SET state=CASE WHEN $6 AND task.attempts<task.max_attempts THEN 'queued' ELSE 'failed' END,
		available_at=CASE WHEN $6 AND task.attempts<task.max_attempts THEN clock_timestamp()+($7::bigint*interval '1 microsecond') ELSE task.available_at END,
		lease_owner=NULL,lease_until=NULL,error_code=$5,updated_at=clock_timestamp()
		WHERE task.task_id=$1 AND task.lease_owner=$2 AND task.config_epoch=$3 AND task.fencing_token=$4 AND task.state='running'
		AND task.lease_until>clock_timestamp() AND EXISTS(SELECT 1 FROM coordination.instances i JOIN coordination.runtime r
		ON r.singleton=true AND r.epoch=i.config_epoch JOIN coordination.workflows w ON w.workflow_id=task.workflow_id
		AND w.state='running' WHERE i.instance_id=$2 AND i.config_epoch=$3 AND i.lease_until>clock_timestamp())
		AND task.workflow_id=$8`, taskID, owner, epoch, token, errorCode, retryable, retryAfter.Microseconds(), workflowID)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTaskNotOwned
	}
	if err := tx.QueryRow(ctx, `SELECT state='queued' FROM coordination.tasks WHERE task_id=$1`, taskID).Scan(&retry); err != nil {
		return err
	}
	if !retry {
		if err := settleReadyJoinTasks(ctx, tx, workflowID, workflowRetention); err != nil {
			return err
		}
	}
	return tx.Commit(ctx)
}

func RetryTask(ctx context.Context, pool sqldb.Pool, owner, targetWorkflowID, taskID uuid.UUID, epoch int64) error {
	if ctx == nil || pool == nil || owner == uuid.Nil || targetWorkflowID == uuid.Nil || taskID == uuid.Nil || epoch <= 0 {
		return ErrCoordinatorInvalid
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	if err := verifyCoordinatorInstance(ctx, tx, owner, epoch); err != nil {
		return err
	}
	var workflowID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT workflow.workflow_id FROM coordination.workflows AS workflow
		JOIN coordination.tasks AS task ON task.workflow_id=workflow.workflow_id
		WHERE workflow.workflow_id=$1 AND task.task_id=$2 AND task.task_kind='operation' AND task.state='failed'
		AND workflow.state='failed' FOR UPDATE OF workflow`, targetWorkflowID, taskID).Scan(&workflowID)
	if errors.Is(err, sqldb.ErrNoRows) {
		return ErrTaskMissing
	}
	if err != nil {
		return err
	}
	tag, err := tx.Exec(ctx, `UPDATE coordination.tasks AS task SET state='queued',attempts=0,available_at=clock_timestamp(),
		lease_owner=NULL,lease_until=NULL,error_code=NULL,result=NULL,config_epoch=$3,updated_at=clock_timestamp()
		WHERE task.task_id=$1 AND task.workflow_id=$2 AND task.task_kind='operation' AND task.state='failed'`, taskID, workflowID, epoch)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return ErrTaskMissing
	}
	if _, err := tx.Exec(ctx, `UPDATE coordination.tasks SET state='queued',attempts=0,available_at=clock_timestamp(),
		lease_owner=NULL,lease_until=NULL,error_code=NULL,result=NULL,config_epoch=$2,updated_at=clock_timestamp()
		WHERE workflow_id=$1 AND state='cancelled' AND error_code IN ('workflow_failed','dependency_failed') AND NOT (SELECT cancel_requested FROM coordination.workflows WHERE workflow_id=$1)`, workflowID, epoch); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE coordination.workflows SET state='queued',result=NULL,expires_at=NULL,config_epoch=$2,updated_at=clock_timestamp()
		WHERE workflow_id=$1`, workflowID, epoch); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

type rowScanner interface{ Scan(...any) error }

func scanTask(row rowScanner) (Task, error) {
	var task Task
	var kind string
	var taskClass, operationID sql.NullString
	var contractVersion sql.NullInt32
	var leaseOwner, parent uuid.NullUUID
	var leaseUntil sql.NullTime
	var errorCode sql.NullString
	var payload, result []byte
	err := row.Scan(&task.ID, &task.WorkflowID, &kind, &taskClass, &operationID, &contractVersion,
		&task.EmissionKey, &task.IdempotencyKey, &payload, &task.State, &task.Attempts, &task.MaxAttempts, &task.AvailableAt, &leaseOwner,
		&leaseUntil, &task.FencingToken, &task.ConfigEpoch, &result, &errorCode, &task.CreatedAt, &task.UpdatedAt, &task.Cleanup, &parent)
	if errors.Is(err, sqldb.ErrNoRows) {
		return Task{}, ErrTaskMissing
	}
	if err != nil {
		return Task{}, err
	}
	task.ParentTaskID = parent.UUID
	task.Kind = coordination.TaskKind(kind)
	if task.Kind == coordination.TaskKindOperation {
		if !taskClass.Valid || !operationID.Valid || !contractVersion.Valid {
			return Task{}, ErrCoordinatorInvalid
		}
		task.Operation = &coordination.OperationRef{ClassID: taskClass.String, ID: operationID.String,
			Version: int(contractVersion.Int32)}
	}
	task.Payload = append(json.RawMessage(nil), payload...)
	task.Result = append(json.RawMessage(nil), result...)
	if errorCode.Valid {
		task.ErrorCode = errorCode.String
	}
	if leaseOwner.Valid {
		task.LeaseOwner = leaseOwner.UUID
	}
	if leaseUntil.Valid {
		value := leaseUntil.Time
		task.LeaseUntil = &value
	}
	return task, nil
}

func scanTasks(rows sqldb.Rows) ([]Task, error) {
	tasks := make([]Task, 0)
	for rows.Next() {
		task, err := scanTask(rows)
		if err != nil {
			return nil, err
		}
		tasks = append(tasks, task)
	}
	return tasks, rows.Err()
}

func verifyCoordinatorInstance(ctx context.Context, tx interface {
	QueryRow(context.Context, string, ...any) sqldb.Row
}, instanceID uuid.UUID, epoch int64) error {
	if instanceID == uuid.Nil || epoch <= 0 {
		return ErrCoordinatorInvalid
	}
	var valid bool
	err := tx.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM coordination.instances i JOIN coordination.runtime r
		ON r.singleton=true AND r.epoch=i.config_epoch WHERE i.instance_id=$1 AND i.config_epoch=$2 AND i.lease_until>clock_timestamp())`, instanceID, epoch).Scan(&valid)
	if err != nil {
		return err
	}
	if !valid {
		return ErrCoordinatorLeaseLost
	}
	return nil
}

func validCoordinatorJSON(payload json.RawMessage) bool {
	if len(payload) == 0 || len(payload) > maxCoordinatorPayloadBytes || !utf8.Valid(payload) || !json.Valid(payload) {
		return false
	}
	var object map[string]json.RawMessage
	return json.Unmarshal(payload, &object) == nil && object != nil
}

func validCoordinatorIdempotencyKey(value string) bool {
	if value == "" || len(value) > 256 || !utf8.ValidString(value) || strings.TrimSpace(value) != value {
		return false
	}
	for _, char := range value {
		if unicode.IsControl(char) {
			return false
		}
	}
	return true
}

func equalBytes(left, right []byte) bool {
	if len(left) != len(right) {
		return false
	}
	for index := range left {
		if left[index] != right[index] {
			return false
		}
	}
	return true
}
