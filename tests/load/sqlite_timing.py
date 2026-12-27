"""Generate a private Go overlay, rejecting changed measurement sites."""
import json


def overlay(root, scratch):
    mapping = {}

    def instrument(relative, edits):
        original = root / relative
        source = original.read_text()
        for before, after, count in edits:
            if source.count(before) != count:
                raise ValueError(f"{relative}: unexpected measurement site {before}")
            source = source.replace(before, after)
        target = scratch / original.name
        if target.exists() or source.count("import (") != 1:
            raise ValueError(f"{relative}: invalid overlay destination or imports")
        target.write_text(source.replace("import (", 'import (\n "github.com/Zubrium/core/v2/tests/load/timing"'))
        mapping[str(original)] = str(target)

    def deferred(site, timer):
        return site, site + "\n defer timing." + timer + ".Start()()", 1

    def measured(call, timer, result):
        return call, f"func() {result} {{ defer timing.{timer}.Start()(); return {call} }}()", 1

    instrument("infrastructure/db/adapters/sqlite/sqlite_pool.go", [
        deferred("func (d *SQLiteDatabase) acquireWriter(ctx context.Context) (func(), error) {", "Writer"),
        deferred("func sqliteGORMExec(ctx context.Context, orm *gorm.DB, query string, args ...any) (sqldb.CommandTag, error) {", "Exec"),
        deferred("func (r sqliteRow) Scan(dest ...any) error {", "Row"),
        measured("p.database.orm.WithContext(ctx).Begin()", "Begin", "*gorm.DB"),
        measured("c.orm.WithContext(ctx).Begin()", "Begin", "*gorm.DB"),
        measured("t.tx.Commit().Error", "Commit", "error"),
    ])
    for backend in ("fs", "s3"):
        edits = [deferred(f"func (s *{backend.upper()}) Put(ctx context.Context, key string, body io.Reader, size int64, contentType string) error {{", "Put")]
        if backend == "fs":
            edits.extend([("copyErr = f.Sync()", "copyErr = func() error { defer timing.FileSync.Start()(); return f.Sync() }()", 1),
                          ("return f.Sync()\n", "defer timing.DirSync.Start()()\n return f.Sync()\n", 1)])
        instrument(f"infrastructure/storage/{backend}/{backend}.go", edits)
    instrument("tests/load/fixture/fixture.go", [
        ('"admission": f.admission.snapshot(),', '"admission": f.admission.snapshot(), "sqlite_timing": timing.Snapshot(),', 1)
    ])
    path = scratch / "sqlite-timing.json"
    path.write_text(json.dumps({"Replace": mapping}))
    return path


def verify(metrics, backend):
    required = ["writer", "begin", "exec", "row", "commit", "put"]
    if backend == "sqlite-fs":
        required += ["file_sync", "dir_sync"]
    for key in required:
        if metrics[key]["count"] <= 0 or metrics[key]["total_ns"] <= 0:
            raise ValueError(f"no timing observations for {key}")
