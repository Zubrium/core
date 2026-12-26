package sqlite

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/Zubrium/core/v2/application/resource"
	"github.com/Zubrium/core/v2/infrastructure/storage/lock"
	gormsqlite "gorm.io/driver/sqlite"
	"gorm.io/gorm"
	"gorm.io/gorm/logger"
	_ "modernc.org/sqlite"
)

type SQLiteConfig struct {
	Path           string
	MaxConnections int
	BusyTimeout    time.Duration
}

type SQLiteDatabase struct {
	SQL           *sql.DB
	orm           *gorm.DB
	path          string
	busyTimeout   time.Duration
	writerGate    chan struct{}
	writerManager *resource.Manager
	lock          *lock.Lock
	mu            sync.Mutex
	closed        bool
	advisory      advisoryLocks
	bus           invalidationBus
}

func OpenSQLite(ctx context.Context, cfg SQLiteConfig) (*SQLiteDatabase, error) {
	return open(ctx, cfg, true)
}

// OpenExistingSQLite opens a migrated database without creating a replacement or
// applying migrations. Recovery and offline tools use this strict path.
func OpenExistingSQLite(ctx context.Context, cfg SQLiteConfig) (*SQLiteDatabase, error) {
	return open(ctx, cfg, false)
}

func open(ctx context.Context, cfg SQLiteConfig, allowCreate bool) (*SQLiteDatabase, error) {
	if ctx == nil || cfg.MaxConnections < 1 || cfg.BusyTimeout < time.Millisecond || cfg.Path == "" || !filepath.IsAbs(cfg.Path) ||
		filepath.Clean(cfg.Path) != cfg.Path || cfg.Path == string(filepath.Separator) {
		return nil, errors.New("SQLite requires an absolute database path and explicit positive connection limit")
	}
	parent := filepath.Dir(cfg.Path)
	parentInfo, err := os.Lstat(parent)
	if err != nil || !parentInfo.IsDir() || parentInfo.Mode()&os.ModeSymlink != 0 || parentInfo.Mode().Perm()&0077 != 0 || parentInfo.Mode().Perm()&0700 != 0700 {
		return nil, errors.New("SQLite parent directory must exist, be private, usable, and not be a symlink")
	}
	resolvedParent, err := filepath.EvalSymlinks(parent)
	if err != nil {
		return nil, fmt.Errorf("resolve SQLite parent directory: %w", err)
	}
	cfg.Path = filepath.Join(resolvedParent, filepath.Base(cfg.Path))
	if info, err := os.Lstat(cfg.Path); err == nil && info.Mode()&os.ModeSymlink != 0 {
		return nil, errors.New("SQLite database path must not be a symlink")
	} else if err != nil && !errors.Is(err, os.ErrNotExist) {
		return nil, err
	}
	lock, err := lock.Acquire(cfg.Path + ".website-engine.lock")
	if err != nil {
		return nil, err
	}
	closeLock := true
	defer func() {
		if closeLock {
			_ = lock.Close()
		}
	}()
	if info, err := os.Lstat(cfg.Path); err == nil {
		if !info.Mode().IsRegular() || info.Mode().Perm()&0077 != 0 {
			return nil, errors.New("SQLite database must be a private regular file")
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, err
	} else {
		if !allowCreate {
			return nil, errors.New("SQLite database does not exist")
		}
		f, err := os.OpenFile(cfg.Path, os.O_CREATE|os.O_EXCL|os.O_RDWR, 0600)
		if err != nil {
			return nil, err
		}
		if err := f.Close(); err != nil {
			return nil, err
		}
	}
	if err := os.Chmod(cfg.Path, 0600); err != nil {
		return nil, fmt.Errorf("secure SQLite database file: %w", err)
	}
	dsn := sqliteDSN(cfg.Path, cfg.BusyTimeout)
	db, err := sql.Open("sqlite", dsn)
	if err != nil {
		return nil, fmt.Errorf("open SQLite: %w", err)
	}
	db.SetMaxOpenConns(cfg.MaxConnections)
	db.SetMaxIdleConns(cfg.MaxConnections)
	// Inspect an existing database read-only before changing journal settings.
	if info, statErr := os.Stat(cfg.Path); statErr == nil && info.Size() > 0 {
		if err := verifyExistingSQLiteFormat(ctx, cfg.Path, cfg.BusyTimeout); err != nil {
			_ = db.Close()
			return nil, err
		}
	}
	if err := db.PingContext(ctx); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("connect SQLite: %w", err)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA journal_mode=WAL`); err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("enable SQLite WAL mode: %w", err)
	}
	if err := verifyPragmas(ctx, db, cfg.BusyTimeout); err != nil {
		_ = db.Close()
		return nil, err
	}
	if err := migrateSQLite(ctx, db, allowCreate); err != nil {
		_ = db.Close()
		return nil, err
	}
	orm, err := gorm.Open(gormsqlite.New(gormsqlite.Config{Conn: db, DriverName: "sqlite"}), &gorm.Config{
		SkipDefaultTransaction: true, DisableAutomaticPing: true,
		DisableForeignKeyConstraintWhenMigrating: true, Logger: logger.Discard,
	})
	if err != nil {
		_ = db.Close()
		return nil, fmt.Errorf("initialize SQLite GORM: %w", err)
	}
	closeLock = false
	return &SQLiteDatabase{SQL: db, orm: orm, path: cfg.Path, busyTimeout: cfg.BusyTimeout, writerGate: make(chan struct{}, 1), lock: lock, bus: invalidationBus{subscribers: make(map[uint64]chan string)}}, nil
}

func sqliteDSN(path string, busyTimeout time.Duration) string {
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	query := url.Values{}
	query.Set("mode", "rw")
	query.Set("_txlock", "immediate")
	query.Add("_pragma", "foreign_keys(1)")
	query.Add("_pragma", fmt.Sprintf("busy_timeout(%d)", busyTimeout.Milliseconds()))
	query.Add("_pragma", "synchronous(FULL)")
	u.RawQuery = query.Encode()
	return u.String()
}

func verifyPragmas(ctx context.Context, db *sql.DB, busyTimeout time.Duration) error {
	checks := []struct {
		pragma   string
		expected int
	}{{"foreign_keys", 1}, {"synchronous", 2}, {"busy_timeout", int(busyTimeout.Milliseconds())}}
	for _, check := range checks {
		var value int
		if err := db.QueryRowContext(ctx, "PRAGMA "+check.pragma).Scan(&value); err != nil || value != check.expected {
			return fmt.Errorf("SQLite pragma %s must equal %d", check.pragma, check.expected)
		}
	}
	var mode string
	if err := db.QueryRowContext(ctx, "PRAGMA journal_mode").Scan(&mode); err != nil || mode != "wal" {
		return errors.New("SQLite journal_mode must be WAL")
	}
	return nil
}

func (d *SQLiteDatabase) Close() error {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	if d.closed {
		return nil
	}
	var busy, logFrames, checkpointedFrames int
	if err := d.SQL.QueryRowContext(context.Background(), `PRAGMA wal_checkpoint(TRUNCATE)`).Scan(&busy, &logFrames, &checkpointedFrames); err != nil {
		return fmt.Errorf("checkpoint SQLite WAL before close: %w", err)
	}
	if busy != 0 || logFrames >= 0 && checkpointedFrames != logFrames {
		return errors.New("SQLite WAL checkpoint did not complete")
	}
	if err := d.SQL.Close(); err != nil {
		return err
	}
	if err := d.lock.Close(); err != nil {
		return err
	}
	d.closed = true
	return nil
}

// SetWriterAdmission installs the runtime's single-writer scheduler before
// the database is shared with services.
func (d *SQLiteDatabase) SetWriterAdmission(manager *resource.Manager) {
	d.writerManager = manager
}
