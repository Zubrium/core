## Purpose

Определяет действующие требования и границы контракта «Credential session storage modes».

## Детальные требования

### Credential session storage modes

#### Status and scope

Core owns credential-bound sessions. The MariaDB backend is a target of
[SPEC-database.md](../database/spec.md) and requires acceptance evidence.
The host chooses a storage mode explicitly when creating a session. Existing CDN
user sessions remain persistent. HTTP cookies, CSRF and Origin policy remain
the responsibility of Presentation.

#### Modes

| Property | persistent | ephemeral |
| --- | --- | --- |
| Storage | Core PostgreSQL, SQLite or MariaDB | Core process memory |
| Restart | Survives if still valid | Lost |
| Replicas | Shared database | Only the issuing process |
| Credential and principal checks | Every use | Every use |
| Idle and absolute expiry, revocation | Supported | Supported |

Both modes exchange a valid credential for an opaque, cryptographically random
token bound to that exact credential. Store only a token digest, never the raw
token or credential. Return the token only at creation. Preserve the existing
persistent token format. Give ephemeral tokens a distinct, validated prefix so
lookup selects exactly one store. A missing token never triggers a lookup in
the other store.

#### Contract

- Session creation requires an explicit mode, `persistent` or `ephemeral`.
  Reject missing and unknown modes. Update all callers together.
- Authenticate, revoke and capability use share the same public session
  contract. Direct credential authentication remains a separate operation.
- On every authentication and every protected Core operation, resolve the
  linked credential and principal against authoritative Core storage. Reject
  revoked or expired credentials and inactive principals. Enforce current
  permissions through the existing authorization checks.
- Never treat cached principal data as current authorization. If authoritative
  storage is unavailable, deny access and surface the availability error.
- Set idle and absolute deadlines using the existing configured TTL rules.
  Successful use may extend idle expiry up to the absolute deadline. An expired
  or revoked session cannot be revived. Define expiry comparisons consistently
  with persistent sessions.
- Revocation makes subsequent uses invalid. Concurrent authentication,
  renewal, revocation and cleanup must not resurrect a revoked session.
- An ephemeral cache miss, restart, or request reaching another process
  invalidates the session. The caller must authenticate again. Do not recover
  from the token or silently switch stores.

#### Memory and lifecycle

Use a concurrency-safe, bounded Core-owned store with explicit capacity
configuration. Remove expired entries and clear the store on shutdown.
Reject creation when capacity remains exhausted after expiry cleanup. Do not
silently evict live sessions. Do not log tokens or token digests.

Ephemeral records need the session identifier, credential identifier, token
digest and timestamps. Resolve the linked credential by identifier without
retaining its secret. A credential lookup must verify its current status and
return the current principal. No ephemeral session rows are written to SQL.
Persistent storage continues to use the Atlas-managed schema.

#### Acceptance

Test both modes against the same behavioral suite where applicable.

- Valid creation, authentication, protected operation and revocation.
- Missing or invalid mode, malformed token, wrong credential and unknown token.
- Credential revocation and expiry, principal deactivation and permission changes
  after creation, including protected operations using a previously obtained
  session handle.
- Idle renewal, absolute expiry and boundary times.
- Concurrent revoke/authenticate/cleanup without resurrection or races.
- Ephemeral capacity, cleanup, process restart and another process's cache miss.
- Database outage fails closed for both modes. Ephemeral creation and use do
  not insert session rows.
- PostgreSQL, SQLite and MariaDB persistent regression tests, memory-store race tests,
  and CDN integration tests with an explicit persistent mode.

#### CDN integration

Pin a published Core version containing the new contract, update the Core
adapter and all session creation calls to explicitly request `persistent`.
Keep existing user session behavior, HTTP transport and security policy.
Verify login, authenticated requests, credential revocation, logout and
restart with disposable storage. Do not enable ephemeral sessions in user
flows as part of this change.

#### SQL write budget

On a fresh persistent session, 100 successful authentications before the
renewal interval must perform 100 authoritative lookups and no writes.
The first request at the interval must update exactly one row. Another
request with the same timestamp must perform no additional write. Count
executions at the repository boundary on SQLite, PostgreSQL and MariaDB.

## Requirements

### Requirement: Credential session storage modes

Система MUST обеспечивать следующее поведение: Следующее использование сессии отклоняется. Полный контракт и ограничения приведены в разделе «Детальные требования».

#### Scenario: Проверка контракта

- **WHEN** Credential сессии отозван после создания handle
- **THEN** Следующее использование сессии отклоняется
