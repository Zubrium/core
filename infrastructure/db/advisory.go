package db

import (
	"context"
	"time"
)

func LockAdvisory(ctx context.Context, conn Conn, key string) error {
	// Waiting for a session lock must not occupy SQL admission needed by the
	// holder to finish and unlock. The pinned budget already bounds this wait.
	_, err := advisoryConnection(conn).Exec(ctx, `SELECT pg_advisory_lock(hashtextextended($1,0))`, key)
	return err
}

func advisoryConnection(conn Conn) Conn {
	if pinned, ok := conn.(*leasedConn); ok {
		return pinned.Conn
	}
	return conn
}

func ReleaseAdvisoryLocks(conn Conn, keys []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := len(keys) - 1; i >= 0; i-- {
		var unlocked bool
		if err := advisoryConnection(conn).QueryRow(ctx, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, keys[i]).Scan(&unlocked); err != nil || !unlocked {
			conn.Discard()
			return
		}
	}
	conn.Release()
}
