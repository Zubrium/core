# MariaDB shard startup rollback

| Input | Expected | Result |
|---|---|---|
| System and first shard initialized, second absent | Startup fails at second shard | PASS, 2/2 |
| Inspect MariaDB sessions after failure | No retained system or first-shard sessions | PASS, 2/2 |
| Create, initialize and grant the third database | Corrected startup and shutdown succeed | PASS, 2/2 |
| Remove labelled container, network and path | Resources absent | PASS, 2/2 |

`CORE_TEST_STARTUP_ATLAS=<atlas-1.3.0> GOFLAGS=-race bash tests/replica/mariadb-startup-rollback.sh`
ran on MariaDB 11.4. Runs `c725322e28a68c08` and
`493788aa291239db` used loopback ports 55507 and 55570. Each used a new
labelled container, tmpfs, network, three scoped runtime identities and
three disposable databases. The third database was created after failure.
The script checked cleanup. Earlier attempts with one runtime identity
for multiple databases were rejected by the table-grant validator.
The corrected tests use separate identities with table-level grants.

This verifies local pool cleanup. Independent physical failure domains remain
a separate acceptance gate.
