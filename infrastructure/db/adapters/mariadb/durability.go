package mariadb

import "fmt"

const durabilitySQL = `SELECT @@global.innodb_flush_log_at_trx_commit,
	@@global.log_bin, @@global.sync_binlog`

func checkDurability(flush, binaryLog, syncBinaryLog int64) error {
	if flush != 1 || (binaryLog != 0 && binaryLog != 1) || (binaryLog == 1 && syncBinaryLog != 1) {
		return fmt.Errorf("unsafe MariaDB durability settings: innodb_flush_log_at_trx_commit=%d log_bin=%d sync_binlog=%d",
			flush, binaryLog, syncBinaryLog)
	}
	return nil
}
