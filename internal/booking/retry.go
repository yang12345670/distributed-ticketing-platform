package booking

import (
	"context"
	"errors"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/go-sql-driver/mysql"
)

// InnoDB rolls back the entire victim transaction on 1213. Only retry that
// explicit outcome. A network error during COMMIT has an unknown outcome and
// must be reconciled by the caller with the original idempotency key.
func retryDeadlock[T any](ctx context.Context, fn func() (T, error)) (T, error) {
	for attempt := 0; ; attempt++ {
		o, err := fn()
		var dbErr *mysql.MySQLError
		if err == nil || attempt >= 3 || !errors.As(err, &dbErr) || dbErr.Number != 1213 {
			return o, err
		}
		slog.Warn("retrying rolled-back order transaction", "retry", attempt+1)
		delay := time.Millisecond << attempt
		select {
		case <-ctx.Done():
			var zero T
			return zero, ctx.Err()
		case <-time.After(delay + rand.N(delay)):
		}
	}
}
