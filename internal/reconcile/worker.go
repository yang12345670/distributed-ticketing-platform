package reconcile

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"time"
)

// State is bounded even if every order disagrees. It contains the current
// keyset positions and up to three example record keys per failure category.
type State struct {
	Current   sweep     `json:"current"`
	Last      *Report   `json:"last,omitempty"`
	CheckedAt time.Time `json:"checkedAt,omitzero"`
	// Only the replica that commits a page logs its new examples.
	NewExamples []Example `json:"-"`
}

// Step serializes workers on one checkpoint row. Each invocation scans at
// most limit records per source, even across a rolling application restart.
// A page and its new cursors commit atomically. Business tables are read by
// consistent non-locking selects. Another replica can resume on failure.
func Step(ctx context.Context, db *sql.DB, interval, grace, limit int) (state State, finished bool, err error) {
	if interval < 1 || grace < 0 || limit < 1 || limit > 4096 {
		return State{}, false, errors.New("invalid reconciliation settings")
	}
	tx, err := db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead})
	if err != nil {
		return State{}, false, err
	}
	defer tx.Rollback()
	var data []byte
	var due bool
	var utc, local time.Time
	err = tx.QueryRowContext(ctx, `SELECT checkpoint,next_scan<=UTC_TIMESTAMP(6),UTC_TIMESTAMP(6),CURRENT_TIMESTAMP(6)
 FROM reconciliation WHERE id=1 FOR UPDATE`).Scan(&data, &due, &utc, &local)
	if err != nil {
		return State{}, false, err
	}
	if err = json.Unmarshal(data, &state); err != nil {
		return State{}, false, err
	}
	if !due {
		return state, false, nil
	}
	previous := len(state.Current.Examples)
	finished, err = state.Current.page(ctx, tx, utc, local, grace, limit)
	if err != nil {
		return State{}, false, err
	}
	state.CheckedAt = utc
	state.NewExamples = state.Current.Examples[previous:]
	if finished {
		complete := state.Current.Report
		state.Last = &complete
		state.Current = sweep{}
	}
	data, err = json.Marshal(state)
	if err != nil {
		return State{}, false, err
	}
	_, err = tx.ExecContext(ctx, `UPDATE reconciliation SET checkpoint=?,next_scan=TIMESTAMPADD(SECOND,?,UTC_TIMESTAMP(6)) WHERE id=1`, string(data), interval)
	if err != nil {
		return State{}, false, err
	}
	if err = tx.Commit(); err != nil {
		return State{}, false, err
	}
	return state, finished, nil
}
