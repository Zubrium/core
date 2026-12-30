# CDN v3 compatibility preflight

Base CDN `dev_v2` at `3bec718`, Core `fe517c7`. The CDN checkout remained
unchanged. A disposable Git archive used a workspace-only replacement of
`github.com/Zubrium/core/v3` pointing at the Core checkout. No RC was published.

The initial main tests failed because the new Core requires a positive pinned
connection budget in addition to SQL admission and the PostgreSQL LISTEN
connection. The [candidate patch](core-v3-cdn-budget-preflight.patch) adds
`pinned_connections` to both examples and configuration, validates the combined
budget, and updates test fixtures and boundary expectations. It applies to
`3bec718` and was checked against the tested candidate. Apply and review it
when the accepted Core RC is available, then pin that published version.
The patch has zero context lines. Verify the base commit and use
`git apply --unidiff-zero --check` before applying it with `--unidiff-zero`.

| Check | Result |
|---|---|
| `go build ./...` per module | 20/20 passed |
| `go vet -overlay=... ./...` per module | 20/20 passed |
| `go test -count=1 -overlay=... ./...` per module | 20/20 passed |
| `go build -tags=full ./...` and `go test -tags=full -count=1 -overlay=... ./...` in main | Passed |
| Admin typecheck, test, build and `pnpm lint` | Passed |

The frontend build generated the embedded assets before the full-profile test.
The initial full-profile attempt without built assets failed its Admin asset
check. External integration gates and browser E2E were not configured in this
preflight. This is compilation and local test evidence, not RC or CDN release
acceptance.

Run `60c6410833407411` used only the newly created
`/Volumes/Data/core-v3-cdn-preflight-60c6410833407411` directory for the
frontend installation, build, temporary files and Go cache. No production
services or user databases were used.

Cleanup verified the two run-owned paths were absent after removal:
`/Volumes/Data/core-v3-cdn-preflight-60c6410833407411` and
`/private/tmp/cdn-v3-preflight.jkBucP`. The SSD run marker and local run
manifest were checked before removal. The original CDN checkout stayed clean.
