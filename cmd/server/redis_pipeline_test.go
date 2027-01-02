package main

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"github.com/redis/go-redis/v9"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestRedisBatchIsolation(t *testing.T) {
	client := testLimits(t, []byte(rand.Text())).client
	client.AddHook(&redisPipeline{client: client, window: time.Millisecond})
	key := "batch:" + rand.Text()
	defer client.Del(context.Background(), key)
	start := make(chan struct{})
	var wg sync.WaitGroup
	var winners atomic.Int64
	// An uncached script must retry only its own NOSCRIPT result. Unrelated
	// successful commands must survive deliberate errors in the same pipeline.
	script := redis.NewScript("return ARGV[1] -- " + rand.Text())
	for i := range 192 {
		wg.Go(func() {
			<-start
			ctx := t.Context()
			switch i % 3 {
			case 0:
				s := fmt.Sprint(i)
				if got, err := script.Run(ctx, client, nil, s).Text(); err != nil || got != s {
					t.Errorf("reply %q, %v", got, err)
				}
			case 1:
				if err := client.Eval(ctx, "return redis.error_reply('ERR isolated')", nil).Err(); err == nil || err.Error() != "ERR isolated" {
					t.Errorf("unexpected error: %v", err)
				}
			case 2:
				won, err := client.SetNX(ctx, key, i, time.Minute).Result()
				if err != nil {
					t.Error(err)
				}
				if won {
					winners.Add(1)
				}
			}
		})
	}
	close(start)
	wg.Wait()
	if winners.Load() != 1 {
		t.Fatal("expected one atomic lease")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if err := client.Set(ctx, key, "cancelled", 0).Err(); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if got, err := client.Get(t.Context(), key).Result(); err != nil || got == "cancelled" {
		t.Fatal("canceled write reached Redis")
	}
}
