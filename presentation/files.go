package presentation

import (
	"context"

	"github.com/Zubrium/core/v2/presentation/handlers"
)

var ErrFileNotFound = handlers.ErrFileNotFound
var ErrRevisionConflict = handlers.ErrRevisionConflict
var ErrFileSetConflict = handlers.ErrFileSetConflict
var ErrUploadInProgress = handlers.ErrUploadInProgress
var ErrRequestConflict = handlers.ErrRequestConflict
var ErrRequestDeleted = handlers.ErrRequestDeleted
var ErrChecksumMismatch = handlers.ErrChecksumMismatch
var ErrInvalidSearch = handlers.ErrInvalidSearch

type File = handlers.File
type FileSet = handlers.FileSet
type UploadRequestStatus = handlers.UploadRequestStatus

type GroupAuthorizationCapability = handlers.GroupAuthorizationCapability
type StagedFilesCapability = handlers.StagedFilesCapability

// BackupSQLiteDatabase creates an offline image through Core's public
// persistence capability. SQLite and the local object directory must not be
// in use by another Core process.
func BackupSQLiteDatabase(ctx context.Context, cfg DatabaseConfig, objects ObjectStoreConfig, destination string) error {
	return handlers.BackupSQLiteDatabase(ctx, cfg, objects, destination)
}

// RestoreSQLiteDatabase installs a verified offline SQLite image without
// replacing an existing database or applying migrations.
func RestoreSQLiteDatabase(ctx context.Context, backup string, cfg DatabaseConfig, objects ObjectStoreConfig) error {
	return handlers.RestoreSQLiteDatabase(ctx, backup, cfg, objects)
}

type CacheConfig = handlers.CacheConfig
type CacheMode = handlers.CacheMode
type CacheTier = handlers.CacheTier
type CacheRetry = handlers.CacheRetry
type CacheSources = handlers.CacheSources
type CacheTargets = handlers.CacheTargets
type CachePrincipalAction = handlers.CachePrincipalAction
type CacheKey = handlers.CacheKey
type CacheStoreConfig = handlers.CacheStoreConfig
type CacheObserver = handlers.CacheObserver
type CacheLabel = handlers.CacheLabel

const CacheModeStrict = handlers.CacheModeStrict
const CacheModeBestEffort = handlers.CacheModeBestEffort
const CacheModeOff = handlers.CacheModeOff
const CacheTierRequired = handlers.CacheTierRequired
const CacheTierOptional = handlers.CacheTierOptional
