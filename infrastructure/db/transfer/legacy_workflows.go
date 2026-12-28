package transfer

import (
	"encoding/hex"
	"errors"
	"regexp"
	"strings"

	"gorm.io/gorm"
)

// LegacyWorkflowAdoption explicitly attests that the listed v2 operations retain
// their exact class, ID, version, payload and side-effect semantics in v3.
// Fingerprint is the target Coordinator's complete computed fingerprint.
type LegacyWorkflowAdoption struct {
	TargetFingerprint string                    `json:"target_fingerprint"`
	Operations        []LegacyOperationContract `json:"operations"`
}
type LegacyOperationContract struct {
	Class     string `json:"class"`
	Operation string `json:"operation"`
	Version   int    `json:"version"`
}

var legacyClass = regexp.MustCompile(`^[a-z][a-z0-9.-]{0,63}$`)
var legacyOperation = regexp.MustCompile(`^[a-z][a-z0-9._/-]{0,127}$`)

func (a *LegacyWorkflowAdoption) valid() bool {
	if a == nil || len(a.TargetFingerprint) != 64 || strings.ToLower(a.TargetFingerprint) != a.TargetFingerprint || len(a.Operations) == 0 || len(a.Operations) > 1024 {
		return false
	}
	if _, err := hex.DecodeString(a.TargetFingerprint); err != nil {
		return false
	}
	seen := map[LegacyOperationContract]bool{}
	for _, op := range a.Operations {
		if !legacyClass.MatchString(op.Class) || !legacyOperation.MatchString(op.Operation) || op.Version < 1 || op.Version > 1<<16 || seen[op] {
			return false
		}
		seen[op] = true
	}
	return true
}

func validateLegacyWorkflows(tx *gorm.DB, dialect string, a *LegacyWorkflowAdoption) (int64, error) {
	workflows := transferName("coordination.workflows", dialect)
	tasks := transferName("coordination.tasks", dialect)
	runtime := transferName("coordination.runtime", dialect)
	var pending int64
	if err := tx.Raw("SELECT count(*) FROM " + workflows + " WHERE state IN ('queued','running')").Scan(&pending).Error; err != nil {
		return 0, err
	}
	if pending == 0 {
		return 0, nil
	}
	if !a.valid() {
		return 0, errors.New("active legacy workflows require explicit compatible operation contracts and target fingerprint")
	}
	allowed := map[LegacyOperationContract]bool{}
	for _, op := range a.Operations {
		allowed[op] = true
	}
	var epoch int64
	if err := tx.Raw("SELECT epoch FROM " + runtime + " WHERE singleton=true").Scan(&epoch).Error; err != nil || epoch <= 0 || epoch == int64(^uint64(0)>>1) {
		return 0, errors.New("invalid legacy Coordinator epoch")
	}
	var invalid int64
	query := "SELECT count(*) FROM " + workflows + " WHERE state IN ('queued','running') AND config_epoch<>?"
	if err := tx.Raw(query, epoch).Scan(&invalid).Error; err != nil || invalid != 0 {
		return 0, errors.New("legacy workflow epoch mismatch")
	}
	rows, err := tx.Raw("SELECT t.task_kind,t.task_class_id,t.operation_id,t.contract_version,t.state,t.attempts,t.max_attempts,t.fencing_token,t.config_epoch FROM " + tasks + " t JOIN " + workflows + " w ON w.workflow_id=t.workflow_id WHERE w.state IN ('queued','running') AND t.state IN ('queued','running')").Rows()
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	for rows.Next() {
		var kind, state string
		var class, operation *string
		var version *int
		var attempts, max int
		var fence, taskEpoch int64
		if err = rows.Scan(&kind, &class, &operation, &version, &state, &attempts, &max, &fence, &taskEpoch); err != nil {
			return 0, err
		}
		if taskEpoch != epoch || attempts >= max || fence == int64(^uint64(0)>>1) {
			return 0, errors.New("legacy task requires reconciliation")
		}
		if kind == "join" {
			continue
		}
		if kind != "operation" || class == nil || operation == nil || version == nil || !allowed[LegacyOperationContract{*class, *operation, *version}] {
			return 0, errors.New("legacy task contract is not explicitly compatible")
		}
	}
	if err = rows.Err(); err != nil {
		return 0, err
	}
	return pending, nil
}

// adoptLegacyWorkflows runs after exact-copy verification, inside the quarantined
// destination transaction. Old leases are fenced and never reused.
func adoptLegacyWorkflows(tx *gorm.DB, dialect string, a *LegacyWorkflowAdoption) error {
	if !a.valid() {
		return errors.New("invalid workflow adoption")
	}
	workflows := transferName("coordination.workflows", dialect)
	tasks := transferName("coordination.tasks", dialect)
	runtime := transferName("coordination.runtime", dialect)
	instances := transferName("coordination.instances", dialect)
	var epoch int64
	if err := tx.Raw("SELECT epoch FROM " + runtime + " WHERE singleton=true").Scan(&epoch).Error; err != nil || epoch <= 0 || epoch == int64(^uint64(0)>>1) {
		return errors.New("invalid epoch")
	}
	next := epoch + 1
	// Update tasks before changing the workflow states used by the subquery.
	statements := []struct {
		q    string
		args []any
	}{
		{"UPDATE " + tasks + " SET config_epoch=?,fencing_token=CASE WHEN state='running' THEN fencing_token+1 ELSE fencing_token END,lease_owner=NULL,lease_until=NULL,state=CASE WHEN state='running' THEN 'queued' ELSE state END WHERE workflow_id IN (SELECT workflow_id FROM " + workflows + " WHERE state IN ('queued','running'))", []any{next}},
		{"UPDATE " + workflows + " SET config_epoch=?,state='queued' WHERE state IN ('queued','running')", []any{next}},
		{"DELETE FROM " + instances, nil},
		{"UPDATE " + runtime + " SET fingerprint=?,epoch=? WHERE singleton=true AND epoch=?", []any{a.TargetFingerprint, next, epoch}},
	}
	for _, s := range statements {
		if err := tx.Exec(s.q, s.args...).Error; err != nil {
			return err
		}
	}
	return nil
}
