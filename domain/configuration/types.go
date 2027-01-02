// Package configuration defines the product-owned configuration contract.
package configuration

import (
	"context"
	"encoding/json"
	"errors"
	"regexp"
)

var (
	ErrInvalid     = errors.New("invalid configuration request")
	ErrDenied      = errors.New("configuration access denied")
	ErrConflict    = errors.New("configuration conflict")
	ErrUnknown     = errors.New("configuration outcome unknown")
	ErrUnavailable = errors.New("configuration unavailable")
	// ErrRejected means the handler guarantees that no external effect occurred.
	ErrRejected = errors.New("product rejected operation without effects")
)

type Field struct {
	Type        string           `json:"type"` // string, number, boolean, object, list
	Required    bool             `json:"required"`
	Sensitive   bool             `json:"sensitive,omitempty"`
	Block       bool             `json:"block,omitempty"` // object represented as an HCL block
	Fields      map[string]Field `json:"fields,omitempty"`
	Element     *Field           `json:"element,omitempty"`
	Description string           `json:"description,omitempty"`
}
type Access struct {
	ReadGroup  string `json:"read_group"`
	WriteGroup string `json:"write_group"`
}
type Descriptor struct {
	Type         string           `json:"type"`
	Description  string           `json:"description,omitempty"`
	Fields       map[string]Field `json:"fields"`
	Outputs      map[string]Field `json:"outputs"`
	Operations   []string         `json:"operations"` // create, update, delete, adopt
	Access       Access           `json:"access"`
	JSONSchema   json.RawMessage  `json:"json_schema"`
	SchemaDigest string           `json:"schema_digest"`
}
type Actual struct {
	Exists  bool           `json:"exists"`
	Value   map[string]any `json:"value,omitempty"`
	Outputs map[string]any `json:"outputs,omitempty"`
}
type Change struct {
	Address     string
	OperationID string
	Principal   string
	Action      string
	Desired     map[string]any
	// Actual is the product state verified against the signed plan immediately before Apply.
	// Handlers must use its native revision for conditional mutations.
	Actual Actual
}

// Handler owns product validation, effects and recovery. Errors other than
// ErrRejected may have occurred after an effect and must never be retried.
type Handler interface {
	Read(context.Context, string, string) (Actual, error)
	Validate(context.Context, string, string, map[string]any) []Diagnostic
	Apply(context.Context, Change) (map[string]any, error)
}
type Diagnostic struct {
	Path  string `json:"path,omitempty"`
	Code  string `json:"code"`
	Level string `json:"level"`
}
type Resource struct {
	Address      string         `json:"address"`
	OperationID  string         `json:"operation_id"`
	Intent       string         `json:"intent"` // manage, adopt, delete
	Desired      map[string]any `json:"desired"`
	Dependencies []string       `json:"dependencies"`
}
type Planned struct {
	Address          string       `json:"address"`
	OperationID      string       `json:"operation_id"`
	Action           string       `json:"action"`
	SchemaDigest     string       `json:"schema_digest"`
	ExpectedRevision string       `json:"expected_revision"`
	Permission       string       `json:"permission,omitempty"`
	Diagnostics      []Diagnostic `json:"diagnostics,omitempty"`
}
type ReadRequest struct {
	Source      string `json:"source"`
	Address     string `json:"address,omitempty"`
	OperationID string `json:"operation_id,omitempty"`
}
type Snapshot struct {
	Address          string         `json:"address"`
	OperationID      string         `json:"operation_id,omitempty"`
	Deleted          bool           `json:"deleted,omitempty"`
	Revision         string         `json:"revision"`
	FileID           string         `json:"file_id,omitempty"`
	FileSetID        string         `json:"file_set_id,omitempty"`
	ResolvedDigest   string         `json:"resolved_digest,omitempty"`
	Digest           string         `json:"digest,omitempty"`
	Value            map[string]any `json:"value,omitempty"`
	Outputs          map[string]any `json:"outputs,omitempty"`
	Pending          string         `json:"pending,omitempty"`
	PendingCandidate *Snapshot      `json:"pending_candidate,omitempty"`
	PendingAction    string         `json:"pending_action,omitempty"`
}
type Receipt struct {
	OperationID string    `json:"operation_id"`
	Address     string    `json:"address"`
	Status      string    `json:"status"` // succeeded, rejected, unknown
	Snapshot    *Snapshot `json:"snapshot,omitempty"`
}
type ReadResult struct {
	Actual        *Actual   `json:"actual,omitempty"`
	Configuration *Snapshot `json:"configuration,omitempty"`
	Operation     *Receipt  `json:"operation,omitempty"`
}
type Description struct {
	SystemID  string                `json:"system_id"`
	Resources map[string]Descriptor `json:"resources"`
}
type ApplyRequest struct {
	Resource   Resource `json:"resource"`
	Permission string   `json:"permission"`
}

var identifier = regexp.MustCompile(`^[a-z][a-z0-9_]{0,62}$`)

func ValidName(s string) bool { return identifier.MatchString(s) }

// Reconciler is implemented by products that can prove the outcome of an
// interrupted operation from their own durable business records.
type Reconciler interface {
	Reconcile(context.Context, string, string, string) (Reconciliation, error)
}
type Reconciliation struct {
	Status  string // succeeded, rejected, unknown
	Outputs map[string]any
}
