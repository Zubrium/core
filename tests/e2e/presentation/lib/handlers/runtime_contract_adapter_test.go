//go:build core_test_sources

package handlers

import (
	"context"
	corefiles "github.com/Zubrium/core/v3/domain/files"
	"io"
	"time"

	"github.com/Zubrium/core/v3/domain/access"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

type testRuntime struct{ *Runtime }

func (r testRuntime) StartCoordinator(ctx context.Context, cfg hostconfig.CoordinatorRuntimeConfig) (result error) {
	return r.Runtime.Coordinator().Start(ctx, cfg)
}
func (r testRuntime) ActivateCoordinator(ctx context.Context) error {
	return r.Runtime.Coordinator().Activate(ctx)
}
func (r testRuntime) CoordinatorReady() bool { return r.Runtime.Coordinator().Ready() }
func (r testRuntime) CoordinatorStartupReady(ctx context.Context) error {
	return r.Runtime.Coordinator().CheckStartup(ctx)
}
func (r testRuntime) StopCoordinator(ctx context.Context) error {
	return r.Runtime.Coordinator().Stop(ctx)
}
func (r testRuntime) CoordinatorErrors() <-chan error { return r.Runtime.Coordinator().Errors() }
func (r testRuntime) NewWorkflowClient(taskClass string) (*WorkflowClient, error) {
	return r.Runtime.Coordinator().WorkflowClient(taskClass)
}
func (r testRuntime) NewWorkflowControl() (*WorkflowControl, error) {
	return r.Runtime.Coordinator().WorkflowControl()
}
func (r testRuntime) PutStagedObject(ctx context.Context, session Session, id string, groups []string, size int64, checksum string, body io.Reader) error {
	return r.Runtime.StagedFiles().PutStagedObject(ctx, session, id, groups, size, checksum, body)
}
func (r testRuntime) ReadStagedObject(ctx context.Context, session Session, id string) (io.ReadCloser, int64, string, error) {
	return r.Runtime.StagedFiles().ReadStagedObject(ctx, session, id)
}
func (r testRuntime) DeleteStagedObject(ctx context.Context, session Session, id string) error {
	return r.Runtime.StagedFiles().DeleteStagedObject(ctx, session, id)
}
func (r testRuntime) CreateFile(ctx context.Context, class corefiles.Class, session Session, requestKey string, groups []string, metadata map[string]string, contentType string, size int64, body io.Reader) (string, error) {
	return r.Runtime.Files().CreateFile(ctx, class, session, requestKey, groups, metadata, contentType, size, body)
}
func (r testRuntime) CreateFileVerified(ctx context.Context, class corefiles.Class, session Session, requestKey string, groups []string, metadata map[string]string, contentType string, size int64, expectedSHA256 string, body io.Reader) (string, error) {
	return r.Runtime.Files().CreateFileVerified(ctx, class, session, requestKey, groups, metadata, contentType, size, expectedSHA256, body)
}
func (r testRuntime) ReadFile(ctx context.Context, session Session, id string) (io.ReadCloser, File, error) {
	return r.Runtime.Files().ReadFile(ctx, session, id)
}
func (r testRuntime) ReadFileRange(ctx context.Context, session Session, id string, start, end int64) (io.ReadCloser, File, error) {
	return r.Runtime.Files().ReadFileRange(ctx, session, id, start, end)
}
func (r testRuntime) StatFile(ctx context.Context, session Session, id string) (File, error) {
	return r.Runtime.Files().StatFile(ctx, session, id)
}
func (r testRuntime) ListFiles(ctx context.Context, session Session, group, cursor string, limit int) ([]File, string, error) {
	return r.Runtime.listFiles(ctx, session, group, cursor, limit)
}
func (r testRuntime) UpdateFile(ctx context.Context, session Session, id string, expected int64, metadata map[string]string) error {
	return r.Runtime.updateFile(ctx, session, id, expected, metadata)
}
func (r testRuntime) AddFileToGroup(ctx context.Context, session Session, id, group string, expected int64) error {
	return r.Runtime.Files().AddFileToGroup(ctx, session, id, group, expected)
}
func (r testRuntime) RemoveFileFromGroup(ctx context.Context, session Session, id, group string, expected int64) error {
	return r.Runtime.Files().RemoveFileFromGroup(ctx, session, id, group, expected)
}
func (r testRuntime) DeleteFile(ctx context.Context, session Session, id string, expected int64) error {
	return r.Runtime.Files().DeleteFile(ctx, session, id, expected)
}
func (r testRuntime) CreateManagedFileSet(ctx context.Context, session Session, namespace, name, managementGroup string) (FileSet, error) {
	return r.Runtime.Files().CreateManagedFileSet(ctx, session, namespace, name, managementGroup)
}
func (r testRuntime) GetManagedFileSet(ctx context.Context, session Session, value string) (FileSet, error) {
	return r.Runtime.Files().GetManagedFileSet(ctx, session, value)
}
func (r testRuntime) UpdateManagedFileSet(ctx context.Context, session Session, value string, expected int64, name string) (FileSet, error) {
	return r.Runtime.Files().UpdateManagedFileSet(ctx, session, value, expected, name)
}
func (r testRuntime) DeleteManagedFileSet(ctx context.Context, session Session, value string, expected int64) error {
	return r.Runtime.Files().DeleteManagedFileSet(ctx, session, value, expected)
}
func (r testRuntime) AddFileToManagedSet(ctx context.Context, session Session, setValue, fileValue string, expected int64) (FileSet, error) {
	return r.Runtime.Files().AddFileToManagedSet(ctx, session, setValue, fileValue, expected)
}
func (r testRuntime) RemoveFileFromManagedSet(ctx context.Context, session Session, setValue, fileValue string, expected int64) (FileSet, error) {
	return r.Runtime.Files().RemoveFileFromManagedSet(ctx, session, setValue, fileValue, expected)
}
func (r testRuntime) ListManagedFileSets(ctx context.Context, session Session, namespace, query, cursor string, limit int) ([]FileSet, string, error) {
	return r.Runtime.Files().ListManagedFileSets(ctx, session, namespace, query, cursor, limit)
}
func (r testRuntime) ListFileSet(ctx context.Context, session Session, setID, cursor string, limit int) ([]File, string, error) {
	return r.Runtime.Files().ListFileSet(ctx, session, setID, cursor, limit)
}
func (r testRuntime) SearchFiles(ctx context.Context, session Session, query, group, cursor, setID string, limit int) ([]File, string, error) {
	return r.Runtime.Files().SearchFiles(ctx, session, query, group, cursor, setID, limit)
}
func (r testRuntime) CurrentPrincipal(ctx context.Context, session Session) (Principal, error) {
	return r.Runtime.Identity().CurrentPrincipal(ctx, session)
}
func (r testRuntime) CreatePrincipal(ctx context.Context, session Session, name string, expires *time.Time) (string, string, error) {
	return r.Runtime.IdentityAdmin().CreatePrincipal(ctx, session, name, expires)
}
func (r testRuntime) CreatePrincipalWithAccess(ctx context.Context, session Session, name string, expires *time.Time, canManageAdministrators bool, groups map[string]access.Level) (string, string, error) {
	return r.Runtime.IdentityAdmin().CreatePrincipalWithAccess(ctx, session, name, expires, canManageAdministrators, groups)
}
func (r testRuntime) ListPrincipals(ctx context.Context, session Session) ([]Principal, error) {
	return r.Runtime.IdentityAdmin().ListPrincipals(ctx, session)
}
func (r testRuntime) SetPrincipalManagement(ctx context.Context, session Session, value string, enabled bool) error {
	return r.Runtime.IdentityAdmin().SetPrincipalManagement(ctx, session, value, enabled)
}
func (r testRuntime) DeactivatePrincipal(ctx context.Context, session Session, value string) error {
	return r.Runtime.IdentityAdmin().DeactivatePrincipal(ctx, session, value)
}
func (r testRuntime) IssueCredential(ctx context.Context, session Session, value string, expires *time.Time) (string, string, error) {
	return r.Runtime.IdentityAdmin().IssueCredential(ctx, session, value, expires)
}
func (r testRuntime) ListCredentials(ctx context.Context, session Session, value string) ([]Credential, error) {
	return r.Runtime.IdentityAdmin().ListCredentials(ctx, session, value)
}
func (r testRuntime) RevokeCredential(ctx context.Context, session Session, value string) error {
	return r.Runtime.IdentityAdmin().RevokeCredential(ctx, session, value)
}
func (r testRuntime) SetGroupAccess(ctx context.Context, session Session, target, group string, level access.Level) error {
	return r.Runtime.IdentityAdmin().SetGroupAccess(ctx, session, target, group, level)
}
func (r testRuntime) GroupAccess(ctx context.Context, session Session, target, group string) (access.Level, error) {
	return r.Runtime.IdentityAdmin().GroupAccess(ctx, session, target, group)
}
func (r testRuntime) ListAccessGroups(ctx context.Context, session Session) ([]Group, error) {
	return r.Runtime.IdentityAdmin().ListAccessGroups(ctx, session)
}
func (r testRuntime) RegisterDataModule(descriptor ModuleDataDescriptor) (*ModuleDataStore, error) {
	return r.Runtime.Data().RegisterDataModule(descriptor)
}
func (r testRuntime) Authenticate(ctx context.Context, secret string) (Session, error) {
	return r.Runtime.IdentityAdmin().Authenticate(ctx, secret)
}
func (r testRuntime) CreateSession(ctx context.Context, credential string, mode SessionMode) (CreatedSession, error) {
	return r.Runtime.Sessions().CreateSession(ctx, credential, mode)
}
func (r testRuntime) AuthenticateSession(ctx context.Context, token string) (Session, Principal, error) {
	return r.Runtime.Sessions().AuthenticateSession(ctx, token)
}
func (r testRuntime) RevokeSession(ctx context.Context, token string) error {
	return r.Runtime.Sessions().RevokeSession(ctx, token)
}
