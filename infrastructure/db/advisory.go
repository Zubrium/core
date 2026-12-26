package db

import (
	"context"
	"time"
)

func LockAdvisory(ctx context.Context, conn Conn, key string) error {
	_, err := conn.Exec(ctx, `SELECT pg_advisory_lock(hashtextextended($1,0))`, key)
	return err
}

func ReleaseAdvisoryLocks(conn Conn, keys []string) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for i := len(keys) - 1; i >= 0; i-- {
		var unlocked bool
		if err := conn.QueryRow(ctx, `SELECT pg_advisory_unlock(hashtextextended($1,0))`, keys[i]).Scan(&unlocked); err != nil || !unlocked {
			conn.Discard()
			return
		}
	}
	conn.Release()
}
