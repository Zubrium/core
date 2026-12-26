"""Adapt the tagged baseline's test fixture to the same real storage matrix.

Only files in the temporary git archive are changed. Production code is untouched.
"""
from pathlib import Path


def replace_once(text, old, new):
    if text.count(old) != 1:
        raise ValueError(f"baseline fixture anchor not unique: {old[:60]}")
    return text.replace(old, new, 1)


def adapt(baseline: Path, current: Path):
    path = baseline / 'tests/load/fixture/fixture.go'
    old = path.read_text()
    new = (current / 'tests/load/fixture/fixture.go').read_text()
    old = replace_once(old, '"io"', '"io"\n mysql "github.com/go-sql-driver/mysql"')
    old = replace_once(old, '"sqlite-fs", "sqlite-s3mock", "postgres-fs", "postgres-s3mock", "postgres-s3":',
                       '"sqlite-fs", "sqlite-minio", "sqlite-s3mock", "postgres-fs", "postgres-minio", "postgres-s3mock", "postgres-s3", "mariadb-fs", "mariadb-minio":')
    begin = ' } else if strings.HasPrefix(opts.Backend, "mariadb-") {'
    start = new.index('} else if strings.HasPrefix(opts.Backend, "mariadb-") {')
    end = new.index('} else {', start)
    maria = new[start:end]
    old = replace_once(old, '} else {\n\t\tdsn, migration := os.Getenv("CORE_LOAD_DATABASE_URL")',
                       maria + '} else {\n\t\tdsn, migration := os.Getenv("CORE_LOAD_DATABASE_URL")')
    start = new.index('case strings.HasSuffix(opts.Backend, "-minio"):')
    end = new.index('case strings.HasSuffix(opts.Backend, "-s3mock"):', start)
    old = replace_once(old, 'case strings.HasSuffix(opts.Backend, "-s3mock"):',
                       new[start:end] + 'case strings.HasSuffix(opts.Backend, "-s3mock"):')
    old = replace_once(old, '} else {\n\t\tf.observer, err = sql.Open("pgx", cfg.Database.URL)',
                       '} else if cfg.Database.Type == core.DatabaseTypeMariaDB {\n f.observer, err = mariaObserver(cfg.Database.URL)\n } else {\n\t\tf.observer, err = sql.Open("pgx", cfg.Database.URL)')
    start = new.index('func mariaObserver(')
    end = new.index('func (f *Fixture) start(', start)
    old += '\n' + new[start:end]
    path.write_text(old)
