package handlers

import (
	"context"
	"errors"
	"path/filepath"
	"time"

	sqliteadapter "github.com/Zubrium/core/v3/infrastructure/db/adapters/sqlite"
	localfs "github.com/Zubrium/core/v3/infrastructure/storage/fs"
	"github.com/Zubrium/core/v3/infrastructure/storage/lock"
	"github.com/Zubrium/core/v3/presentation/lib/bootstrap"
	hostconfig "github.com/Zubrium/core/v3/presentation/lib/config"
)

// BackupSQLiteDatabase creates an offline image through Core's public
// persistence capability. SQLite and the local object directory must not be
// in use by another Core process.
func BackupSQLiteDatabase(ctx context.Context, cfg hostconfig.DatabaseConfig, objects hostconfig.ObjectStoreConfig, destination string) error {
	return withSQLiteOfflineConfig(cfg, objects, func(sqliteConfig sqliteadapter.SQLiteConfig) error {
		return sqliteadapter.BackupSQLite(ctx, sqliteConfig, destination)
	})
}

// RestoreSQLiteDatabase installs a verified offline SQLite image without
// replacing an existing database or applying migrations.
func RestoreSQLiteDatabase(ctx context.Context, backup string, cfg hostconfig.DatabaseConfig, objects hostconfig.ObjectStoreConfig) error {
	return withSQLiteOfflineConfig(cfg, objects, func(sqliteConfig sqliteadapter.SQLiteConfig) error {
		return sqliteadapter.RestoreSQLite(ctx, backup, sqliteConfig)
	})
}

func withSQLiteOfflineConfig(cfg hostconfig.DatabaseConfig, objects hostconfig.ObjectStoreConfig, operation func(sqliteadapter.SQLiteConfig) error) error {
	if cfg.Type != hostconfig.DatabaseTypeSQLite || cfg.URL != "" || cfg.MinConnections != 0 || cfg.MaxConnections < 1 ||
		cfg.ConnectTimeout != 0 || cfg.MaxLifetime != 0 || cfg.MaxIdleTime != 0 || cfg.HealthInterval != 0 ||
		cfg.SQLitePath == "" || cfg.SQLiteBusyTimeout < time.Millisecond {
		return errors.New("offline database operation requires an explicit SQLite configuration without PostgreSQL settings")
	}
	switch objects.Type {
	case string(bootstrap.TypeS3):
		if objects.Directory != "" {
			return errors.New("S3 offline database operation must not configure a filesystem directory")
		}
	case string(bootstrap.TypeFS):
		if objects.S3.Endpoint != "" || objects.S3.Region != "" || objects.S3.Bucket != "" || objects.S3.AccessKey != "" || objects.S3.SecretKey != "" ||
			objects.S3.PathStyle || objects.S3.AllowInsecureHTTP || len(objects.S3.InsecureAllowedHosts) != 0 {
			return errors.New("filesystem offline database operation must not configure S3")
		}
		store, err := localfs.NewFS(objects.Directory)
		if err != nil {
			return err
		}
		defer store.Close()
		lock, err := lock.Acquire(filepath.Join(objects.Directory, ".website-engine.lock"))
		if err != nil {
			return err
		}
		defer lock.Close()
	default:
		return errors.New("offline database operation requires an explicit S3 or filesystem object store")
	}
	return operation(sqliteadapter.SQLiteConfig{Path: cfg.SQLitePath, MaxConnections: int(cfg.MaxConnections), BusyTimeout: cfg.SQLiteBusyTimeout})
}
