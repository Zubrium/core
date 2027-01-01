package handlers

import (
	"context"
	"github.com/Zubrium/core/v3/domain/files"
	"io"
)

// IdentityCapability authenticates a configured Core user and returns
// only its opaque session and public principal summary.
type IdentityCapability interface {
	Authenticate(context.Context, string) (Session, Principal, error)
	CurrentPrincipal(context.Context, Session) (Principal, error)
}

// FilesCapability exposes authorized file and FileSet operations without
// giving a caller access to Runtime, SQL, S3, or identity administration.
type FilesCapability interface {
	CreateFile(context.Context, files.Class, Session, string, []string, map[string]string, string, int64, io.Reader) (string, error)
	CreateFileVerified(context.Context, files.Class, Session, string, []string, map[string]string, string, int64, string, io.Reader) (string, error)
	ReadFile(context.Context, Session, string) (io.ReadCloser, File, error)
	ReadFileRange(context.Context, Session, string, int64, int64) (io.ReadCloser, File, error)
	StatFile(context.Context, Session, string) (File, error)
	SearchFiles(context.Context, Session, string, string, string, string, int) ([]File, string, error)
	UpdateFileWithContentType(context.Context, Session, string, int64, map[string]string, string) error
	AddFileToGroup(context.Context, Session, string, string, int64) error
	RemoveFileFromGroup(context.Context, Session, string, string, int64) error
	DeleteFile(context.Context, Session, string, int64) error
	CreateManagedFileSet(context.Context, Session, string, string, string) (FileSet, error)
	GetManagedFileSet(context.Context, Session, string) (FileSet, error)
	UpdateManagedFileSet(context.Context, Session, string, int64, string) (FileSet, error)
	DeleteManagedFileSet(context.Context, Session, string, int64) error
	AddFileToManagedSet(context.Context, Session, string, string, int64) (FileSet, error)
	RemoveFileFromManagedSet(context.Context, Session, string, string, int64) (FileSet, error)
	ListManagedFileSets(context.Context, Session, string, string, string, int) ([]FileSet, string, error)
	ListFileSet(context.Context, Session, string, string, int) ([]File, string, error)
}

type identityCapability struct{ runtime *Runtime }
type filesCapability struct{ runtime *Runtime }

func (r *Runtime) Identity() IdentityCapability {
	return &identityCapability{runtime: r}
}

func (r *Runtime) Files() FilesCapability {
	return &filesCapability{runtime: r}
}

func (c *identityCapability) Authenticate(ctx context.Context, credential string) (Session, Principal, error) {
	if c == nil || c.runtime == nil {
		return Session{}, Principal{}, ErrUnavailable
	}
	session, actor, err := c.runtime.authenticatePrincipal(ctx, credential)
	if err != nil {
		return Session{}, Principal{}, err
	}
	return session, Principal{ID: actor.ID, Name: actor.Name, Active: actor.Active, CanManageAdministrators: actor.CanManageAdministrators}, nil
}

func (c *filesCapability) runtimeOrError() (*Runtime, error) {
	if c == nil || c.runtime == nil {
		return nil, ErrUnavailable
	}
	if err := c.runtime.valid(); err != nil {
		return nil, err
	}
	return c.runtime, nil
}

func (c *filesCapability) CreateFile(ctx context.Context, class files.Class, session Session, requestKey string, groups []string, metadata map[string]string, contentType string, size int64, body io.Reader) (string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return "", err
	}
	return r.createFile(ctx, class, session, requestKey, groups, metadata, contentType, size, body)
}

func (c *filesCapability) CreateFileVerified(ctx context.Context, class files.Class, session Session, requestKey string, groups []string, metadata map[string]string, contentType string, size int64, checksum string, body io.Reader) (string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return "", err
	}
	return r.createFileVerified(ctx, class, session, requestKey, groups, metadata, contentType, size, checksum, body)
}

func (c *filesCapability) ReadFile(ctx context.Context, session Session, id string) (io.ReadCloser, File, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, File{}, err
	}
	return r.readFile(ctx, session, id)
}

func (c *filesCapability) ReadFileRange(ctx context.Context, session Session, id string, start, end int64) (io.ReadCloser, File, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, File{}, err
	}
	return r.readFileRange(ctx, session, id, start, end)
}

func (c *filesCapability) StatFile(ctx context.Context, session Session, id string) (File, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return File{}, err
	}
	return r.statFile(ctx, session, id)
}

func (c *filesCapability) SearchFiles(ctx context.Context, session Session, query, group, cursor, setID string, limit int) ([]File, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, "", err
	}
	return r.searchFiles(ctx, session, query, group, cursor, setID, limit)
}

func (c *filesCapability) UpdateFileWithContentType(ctx context.Context, session Session, id string, expected int64, metadata map[string]string, contentType string) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	actor, err := r.actor(ctx, session)
	if err != nil {
		return err
	}
	return r.files.UpdateWithContentType(ctx, actor, id, expected, metadata, contentType)
}

func (c *filesCapability) AddFileToGroup(ctx context.Context, session Session, id, group string, expected int64) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.addFileToGroup(ctx, session, id, group, expected)
}

func (c *filesCapability) RemoveFileFromGroup(ctx context.Context, session Session, id, group string, expected int64) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.removeFileFromGroup(ctx, session, id, group, expected)
}

func (c *filesCapability) DeleteFile(ctx context.Context, session Session, id string, expected int64) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.deleteFile(ctx, session, id, expected)
}

func (c *filesCapability) CreateManagedFileSet(ctx context.Context, session Session, namespace, name, managementGroup string) (FileSet, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return FileSet{}, err
	}
	return r.createManagedFileSet(ctx, session, namespace, name, managementGroup)
}

func (c *filesCapability) GetManagedFileSet(ctx context.Context, session Session, id string) (FileSet, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return FileSet{}, err
	}
	return r.getManagedFileSet(ctx, session, id)
}

func (c *filesCapability) UpdateManagedFileSet(ctx context.Context, session Session, id string, expected int64, name string) (FileSet, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return FileSet{}, err
	}
	return r.updateManagedFileSet(ctx, session, id, expected, name)
}

func (c *filesCapability) DeleteManagedFileSet(ctx context.Context, session Session, id string, expected int64) error {
	r, err := c.runtimeOrError()
	if err != nil {
		return err
	}
	return r.deleteManagedFileSet(ctx, session, id, expected)
}

func (c *filesCapability) AddFileToManagedSet(ctx context.Context, session Session, setID, fileID string, expected int64) (FileSet, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return FileSet{}, err
	}
	return r.addFileToManagedSet(ctx, session, setID, fileID, expected)
}

func (c *filesCapability) RemoveFileFromManagedSet(ctx context.Context, session Session, setID, fileID string, expected int64) (FileSet, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return FileSet{}, err
	}
	return r.removeFileFromManagedSet(ctx, session, setID, fileID, expected)
}

func (c *filesCapability) ListManagedFileSets(ctx context.Context, session Session, namespace, query, cursor string, limit int) ([]FileSet, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, "", err
	}
	return r.listManagedFileSets(ctx, session, namespace, query, cursor, limit)
}

func (c *filesCapability) ListFileSet(ctx context.Context, session Session, setID, cursor string, limit int) ([]File, string, error) {
	r, err := c.runtimeOrError()
	if err != nil {
		return nil, "", err
	}
	return r.listFileSet(ctx, session, setID, cursor, limit)
}

var _ IdentityCapability = (*identityCapability)(nil)
var _ FilesCapability = (*filesCapability)(nil)

func (c *identityCapability) CurrentPrincipal(ctx context.Context, session Session) (Principal, error) {
	if c == nil || c.runtime == nil {
		return Principal{}, ErrUnavailable
	}
	return c.runtime.currentPrincipal(ctx, session)
}
