# PostgreSQL shard startup rollback

| Input | Expected | Result |
|---|---|---|
| System and first shard open, second database absent | Startup fails at second shard | PASS, 2/2 runs |
| Inspect PostgreSQL sessions after failure | No prior system or first-shard connections | PASS, 2/2 runs |
| Create the planned second database and restart | Runtime starts and closes | PASS, 2/2 runs |
| Remove labelled container and network, inspect port and path | Resources absent | PASS, 2/2 runs |

`CORE_TEST_STARTUP_ATLAS=<atlas-1.3.0> GOFLAGS=-race bash tests/replica/postgres-startup-rollback.sh`
ran `TestPostgresShardStartupFailureReleasesPools`. Runs `f9ea200758054e23` and
`e6082b6d7aa7e175` used ports 50641 and 50719. Each run created a uniquely
labelled PostgreSQL container with tmpfs, a network, and three disposable
databases. The third database was created after the failure. Both containers,
networks, paths and listeners were independently checked absent. The script
uses the existing PostgreSQL image and fresh per-run credentials.

This covers PostgreSQL pool release. MariaDB server-pool startup rollback and
independent physical failure domains remain separate acceptance work.
