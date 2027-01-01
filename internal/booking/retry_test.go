package booking

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestRetryDeadlock(t *testing.T) {
	for _, tc := range []struct {
		code           uint16
		failures, want int
	}{
		{1213, 2, 3}, {1213, 10, 4}, {1205, 2, 1}, {1062, 2, 1}, {2013, 2, 1},
	} {
		calls := 0
		o, err := retryDeadlock(t.Context(), func() (Order, error) {
			calls++
			if calls <= tc.failures {
				return Order{}, fmt.Errorf("order: %w", &mysql.MySQLError{Number: tc.code})
			}
			return Order{ID: "original"}, nil
		})
		if calls != tc.want || (err == nil) != (tc.failures < tc.want) || (err == nil && o.ID != "original") {
			t.Fatalf("%+v: calls=%d err=%v", tc, calls, err)
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := retryDeadlock(ctx, func() (Order, error) { return Order{}, &mysql.MySQLError{Number: 1213} })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
