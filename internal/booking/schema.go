package booking

import (
	"context"
	"database/sql"
	"errors"
	"fmt"

	"github.com/go-sql-driver/mysql"
	"ticketing/internal/events"
)

// Active seat ownership lives in one row per physical seat. Past orders are
// retained for replay and history. A session can have only one open checkout.
var schema = []string{
	`CREATE TABLE IF NOT EXISTS orders (
    id CHAR(32) PRIMARY KEY,
    owner CHAR(64) NOT NULL,
    request_id VARCHAR(100) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
    seat_id VARCHAR(4) NOT NULL,
    status ENUM('held','cancelled','expired','paid') NOT NULL,
    price INT NOT NULL,
    version INT NOT NULL,
    expires_at DATETIME(6) NOT NULL,
    created_at DATETIME(6) NOT NULL,
    held_by CHAR(64) GENERATED ALWAYS AS (IF(status='held',owner,NULL)) STORED,
    UNIQUE(held_by), UNIQUE(owner,request_id),
    INDEX(owner,created_at), INDEX(status,expires_at)
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS seats (
    id VARCHAR(4) PRIMARY KEY,
    order_id CHAR(32) UNIQUE,
    FOREIGN KEY (order_id) REFERENCES orders(id)
 ) ENGINE=InnoDB`,
	`CREATE TABLE IF NOT EXISTS session_key (
    id TINYINT PRIMARY KEY, secret BINARY(32) NOT NULL
 ) ENGINE=InnoDB`,
	`INSERT IGNORE INTO session_key VALUES(1,RANDOM_BYTES(32))`,
}

func Init(ctx context.Context, db *sql.DB) ([]byte, error) {
	for _, stmt := range append(schema, events.Schema...) {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			return nil, err
		}
	}
	// Upgrade existing outboxes without changing the retry lease. Historical
	// rows receive the migration timestamp. Concurrent starters may race
	// on the same ADD COLUMN, in which case MySQL returns duplicate column.
	var exists int
	if err := db.QueryRowContext(ctx, `SELECT COUNT(*) FROM information_schema.columns
 WHERE table_schema=DATABASE() AND table_name='outbox' AND column_name='enqueued_at'`).Scan(&exists); err != nil {
		return nil, err
	}
	if exists == 0 {
		_, err := db.ExecContext(ctx, "ALTER TABLE outbox ADD COLUMN enqueued_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6)")
		var me *mysql.MySQLError
		if err != nil && (!errors.As(err, &me) || me.Number != 1060) {
			return nil, err
		}
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	for row := 'A'; row <= 'H'; row++ {
		for n := 1; n <= 12; n++ {
			if _, err := tx.ExecContext(ctx, "INSERT IGNORE INTO seats(id) VALUES (?)", fmt.Sprintf("%c%d", row, n)); err != nil {
				return nil, err
			}
		}
	}
	if err = tx.Commit(); err != nil {
		return nil, err
	}
	var key []byte
	err = db.QueryRowContext(ctx, "SELECT secret FROM session_key WHERE id=1").Scan(&key)
	return key, err
}
