package repositories

import (
	"context"
	"errors"
	"time"

	"github.com/Zubrium/core/v2/application/resource"
	"github.com/Zubrium/core/v2/domain/access"
	sqldb "github.com/Zubrium/core/v2/infrastructure/db"
	"github.com/google/uuid"
)

func CreateSession(ctx context.Context, pool sqldb.Pool, credentialHash, sessionHash []byte, now, idleExpiresAt, absoluteUntil time.Time) (access.CredentialSession, error) {
	if pool == nil || len(credentialHash) != 32 || len(sessionHash) != 32 ||
		!idleExpiresAt.After(now) || absoluteUntil.Before(idleExpiresAt) {
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	tx, err := pool.Begin(ctx)
	if err != nil {
		return access.CredentialSession{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()

	var principal access.Principal
	var principalID, credentialID uuid.UUID
	err = tx.QueryRow(ctx, `SELECT c.id,p.id,p.name,p.active,p.can_manage_administrators
		FROM access.credentials c JOIN access.users p ON p.id=c.user_id
		WHERE c.secret_hash=$1 AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>$2) AND p.active
		FOR SHARE OF c,p`, credentialHash, now).
		Scan(&credentialID, &principalID, &principal.Name, &principal.Active, &principal.CanManageAdministrators)
	if errors.Is(err, sqldb.ErrNoRows) {
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	if err != nil {
		return access.CredentialSession{}, err
	}
	principal.ID = principalID.String()
	principal.Active = true
	sessionID, err := uuid.NewRandom()
	if err != nil {
		return access.CredentialSession{}, err
	}
	if _, err := tx.Exec(ctx, `INSERT INTO access.sessions
		(id,credential_id,token_hash,created_at,last_seen_at,idle_expires_at,absolute_expires_at)
		VALUES($1,$2,$3,$4,$4,$5,$6)`, sessionID, credentialID, sessionHash, now, idleExpiresAt, absoluteUntil); err != nil {
		return access.CredentialSession{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return access.CredentialSession{}, err
	}
	return access.CredentialSession{ID: sessionID.String(), CredentialID: credentialID.String(), Principal: principal,
		CreatedAt: now, LastSeenAt: now, IdleExpiresAt: idleExpiresAt, AbsoluteExpires: absoluteUntil}, nil
}

// AuthenticateSession reads current credentials and permissions on every use.
// LastSeenAt records the last renewal; reads inside the interval do not acquire
// a writer. Renewal is guarded by the same live-session predicates as the read.
func AuthenticateSession(ctx context.Context, pool sqldb.Pool, sessionHash []byte, now time.Time, idleTTL, renewInterval time.Duration) (access.CredentialSession, error) {
	if pool == nil || len(sessionHash) != 32 || idleTTL <= 0 || renewInterval <= 0 || renewInterval >= idleTTL {
		return access.CredentialSession{}, access.ErrUnauthorized
	}
	const query = `SELECT s.id::text,c.id::text,p.id::text,p.name,p.active,p.can_manage_administrators,
        s.created_at,s.last_seen_at,s.idle_expires_at,s.absolute_expires_at
        FROM access.sessions s JOIN access.credentials c ON c.id=s.credential_id
        JOIN access.users p ON p.id=c.user_id WHERE s.token_hash=$1 AND s.revoked_at IS NULL
        AND s.idle_expires_at>$2 AND s.absolute_expires_at>$2 AND c.revoked_at IS NULL
        AND (c.expires_at IS NULL OR c.expires_at>$2) AND p.active`
	scan := func(row sqldb.Row) (access.CredentialSession, error) {
		var session access.CredentialSession
		err := row.Scan(&session.ID, &session.CredentialID, &session.Principal.ID, &session.Principal.Name,
			&session.Principal.Active, &session.Principal.CanManageAdministrators, &session.CreatedAt,
			&session.LastSeenAt, &session.IdleExpiresAt, &session.AbsoluteExpires)
		if errors.Is(err, sqldb.ErrNoRows) {
			return access.CredentialSession{}, access.ErrUnauthorized
		}
		return session, err
	}
	session, err := scan(pool.QueryRow(ctx, query, sessionHash, now))
	if err != nil {
		return access.CredentialSession{}, err
	}
	if now.Before(session.LastSeenAt.Add(renewInterval)) {
		return session, nil
	}
	ctx = resource.WithClass(ctx, resource.Critical)
	tx, err := pool.Begin(ctx)
	if err != nil {
		return access.CredentialSession{}, err
	}
	defer func() { _ = tx.Rollback(context.Background()) }()
	_, err = tx.Exec(ctx, `UPDATE access.sessions s
        SET last_seen_at=GREATEST(s.last_seen_at,$2),idle_expires_at=GREATEST(s.idle_expires_at,LEAST($3,s.absolute_expires_at))
        WHERE s.token_hash=$1 AND s.revoked_at IS NULL AND s.idle_expires_at>$2 AND s.absolute_expires_at>$2
          AND s.last_seen_at<=$4
          AND EXISTS(SELECT 1 FROM access.credentials c JOIN access.users p ON p.id=c.user_id
            WHERE c.id=s.credential_id AND p.active AND c.revoked_at IS NULL
            AND (c.expires_at IS NULL OR c.expires_at>$2))`, sessionHash, now, now.Add(idleTTL), now.Add(-renewInterval))
	if err != nil {
		return access.CredentialSession{}, err
	}
	session, err = scan(tx.QueryRow(ctx, query, sessionHash, now))
	if err != nil {
		return access.CredentialSession{}, err
	}
	if err = tx.Commit(ctx); err != nil {
		return access.CredentialSession{}, err
	}
	return session, nil
}

func RevokeSession(ctx context.Context, pool sqldb.Pool, sessionHash []byte, now time.Time) error {
	if pool == nil || len(sessionHash) != 32 {
		return access.ErrUnauthorized
	}
	_, err := pool.Exec(ctx, `UPDATE access.sessions SET revoked_at=COALESCE(revoked_at,$2) WHERE token_hash=$1`, sessionHash, now)
	return err
}

func PruneSessions(ctx context.Context, pool sqldb.Pool, before time.Time, limit int) (int64, error) {
	if pool == nil || before.IsZero() || limit <= 0 {
		return 0, access.ErrInvalid
	}
	tag, err := pool.Exec(ctx, `DELETE FROM access.sessions WHERE id IN (
		SELECT id FROM (SELECT id FROM access.sessions
		WHERE absolute_expires_at<$1 OR idle_expires_at<$1 OR (revoked_at IS NOT NULL AND revoked_at<$1)
		ORDER BY COALESCE(revoked_at,absolute_expires_at),id LIMIT $2) AS expired
	)`, before, limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

func (r IdentityRepository) SessionCredentialByHash(ctx context.Context, hash []byte, now time.Time) (access.SessionCredential, error) {
	if len(hash) != 32 {
		return access.SessionCredential{}, access.ErrUnauthorized
	}
	return sessionCredential(ctx, r.Pool, "c.secret_hash=$1", hash, now)
}

func (r IdentityRepository) SessionCredentialByID(ctx context.Context, id string, now time.Time) (access.SessionCredential, error) {
	if _, err := uuid.Parse(id); err != nil {
		return access.SessionCredential{}, access.ErrUnauthorized
	}
	return sessionCredential(ctx, r.Pool, "c.id=$1", id, now)
}

// The predicate is selected only by the two methods above.
func sessionCredential(ctx context.Context, pool sqldb.Pool, predicate string, value any, now time.Time) (access.SessionCredential, error) {
	if pool == nil {
		return access.SessionCredential{}, errors.New("nil database pool")
	}
	var credential access.SessionCredential
	query := "SELECT c.id::text,p.id::text,p.name,p.active,p.can_manage_administrators FROM access.credentials c JOIN access.users p ON p.id=c.user_id WHERE " + predicate + " AND c.revoked_at IS NULL AND (c.expires_at IS NULL OR c.expires_at>$2) AND p.active"
	err := pool.QueryRow(ctx, query, value, now).Scan(&credential.ID, &credential.Principal.ID, &credential.Principal.Name, &credential.Principal.Active, &credential.Principal.CanManageAdministrators)
	if errors.Is(err, sqldb.ErrNoRows) {
		return access.SessionCredential{}, access.ErrUnauthorized
	}
	return credential, err
}
