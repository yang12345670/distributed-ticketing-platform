package queue

import (
	"context"
	"crypto/rand"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// Each test uses a private set of Redis keys. Never flush the database.
func room(t *testing.T, active, rate int) *Queue {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("set REDIS_ADDR for Redis integration tests")
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	q := NewWithLimits(client, active, rate)
	suffix := ":" + rand.Text()
	for i := range q.keys {
		q.keys[i] += suffix
	}
	t.Cleanup(func() {
		if err := client.Del(context.Background(), q.keys...).Err(); err != nil {
			t.Error(err)
		}
		client.Close()
	})
	return q
}

func mustPoll(t *testing.T, q *Queue, token string) Status {
	t.Helper()
	s, err := q.Poll(t.Context(), token)
	if err != nil {
		t.Fatal(err)
	}
	if s.RetryMs <= 0 || s.RetryMs > 12000 || s.Admitted != (s.Position == 0) || s.Position > s.Depth {
		t.Fatalf("invalid status: %+v", s)
	}
	return s
}

func checkAllowed(t *testing.T, q *Queue, token string, want bool) {
	t.Helper()
	got, err := q.Allowed(t.Context(), token)
	if err != nil || got != want {
		t.Fatalf("Allowed(%q) = %v, %v, want %v", token, got, err, want)
	}
}

func TestInvalidInput(t *testing.T) {
	q := New(nil)
	if _, err := q.Poll(t.Context(), ""); err == nil {
		t.Fatal("empty token accepted")
	}
	if err := q.Observe(t.Context(), -time.Second); err == nil {
		t.Fatal("negative sample accepted")
	}
}

func TestFIFOAndLeave(t *testing.T) {
	q := room(t, 1, 100)
	checkAllowed(t, q, "a", false)
	if !mustPoll(t, q, "a").Admitted {
		t.Fatal("first user should be admitted")
	}
	for _, step := range []struct {
		token    string
		position int
	}{
		{"b", 1}, {"c", 2}, {"b", 1}, {"d", 3},
	} {
		if s := mustPoll(t, q, step.token); s.Position != step.position {
			t.Fatalf("%s position = %d, want %d", step.token, s.Position, step.position)
		}
		checkAllowed(t, q, step.token, false)
	}
	for _, token := range []string{"c", "a", "a"} {
		if err := q.Leave(t.Context(), token); err != nil {
			t.Fatal(err)
		}
	}
	if s := mustPoll(t, q, "d"); s.Position != 1 || s.Depth != 1 {
		t.Fatalf("unexpected position %+v", s)
	}
	checkAllowed(t, q, "b", true)
	checkAllowed(t, q, "a", false)
	checkAllowed(t, q, "d", false)
}

func TestLeaseRenewalAndExpiry(t *testing.T) {
	q := room(t, 1, 100)
	ctx := t.Context()
	now, err := q.client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	setDeadline := func(key, token string, deadline int64) {
		t.Helper()
		if err := q.client.ZAdd(ctx, key, redis.Z{Score: float64(deadline), Member: token}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	mustPoll(t, q, "a")
	setDeadline(q.keys[activeKey], "a", now.Add(5*time.Second).UnixMilli())
	mustPoll(t, q, "b")
	mustPoll(t, q, "c")
	mustPoll(t, q, "a")
	expires, err := q.client.ZScore(ctx, q.keys[activeKey], "a").Result()
	if err != nil || int64(expires) < now.Add(20*time.Second).UnixMilli() {
		t.Fatalf("lease wasn't renewed: %v, %v", expires, err)
	}
	setDeadline(q.keys[activeKey], "a", 0)
	setDeadline(q.keys[heartbeatKey], "b", 0)
	checkAllowed(t, q, "a", false)
	// An expired waiter rejoins at the tail, even if they poll first.
	if s := mustPoll(t, q, "b"); s.Position != 1 || s.Depth != 1 {
		t.Fatalf("expired waiter: %+v", s)
	}
	checkAllowed(t, q, "c", true)
	checkAllowed(t, q, "b", false)
}

func TestLimitAcrossReplicas(t *testing.T) {
	q := room(t, 7, 1000)
	other := *q
	opt := q.client.Options()
	other.client = redis.NewClient(&redis.Options{Addr: opt.Addr, Password: opt.Password})
	defer other.client.Close()
	var wg sync.WaitGroup
	for i := range 64 {
		wg.Go(func() {
			replica := []*Queue{q, &other}[i%2]
			if _, err := replica.Poll(t.Context(), fmt.Sprint(i)); err != nil {
				t.Error(err)
			}
		})
	}
	wg.Wait()
	allowedCount := 0
	for i := range 64 {
		allowed, err := q.Allowed(t.Context(), fmt.Sprint(i))
		if err != nil {
			t.Fatal(err)
		}
		if allowed {
			allowedCount++
		}
	}
	if allowedCount != 7 {
		t.Fatalf("%d admitted, want 7", allowedCount)
	}
	if s := mustPoll(t, q, "new"); s.Depth != 58 || s.Position != 58 {
		t.Fatalf("waiting list: %+v", s)
	}
}

func TestRateAndLatency(t *testing.T) {
	ctx := t.Context()
	q := room(t, 10, 4)
	if err := q.Observe(ctx, 400*time.Millisecond); err != nil {
		t.Fatal(err)
	}
	if !mustPoll(t, q, "a").Admitted {
		t.Fatal("first token missing")
	}
	// A 400ms sample reduces a four-token burst to one. Advance bucket
	// timestamps explicitly so this test never has to sleep for a refill.
	if err := q.client.HSet(ctx, q.keys[bucketKey], "last", 1<<52).Err(); err != nil {
		t.Fatal(err)
	}
	if s := mustPoll(t, q, "b"); s.Admitted {
		t.Fatal("expected throttling despite spare room")
	}
	if err := q.client.HSet(ctx, q.keys[bucketKey], "last", 0).Err(); err != nil {
		t.Fatal(err)
	}
	mustPoll(t, q, "c")
	checkAllowed(t, q, "b", true)
	checkAllowed(t, q, "c", false)

	for range 10 {
		if err := q.Observe(ctx, 10*time.Millisecond); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.client.HSet(ctx, q.keys[bucketKey], "last", 0).Err(); err != nil {
		t.Fatal(err)
	}
	// Recovery allows both c and d in on the same poll.
	if !mustPoll(t, q, "d").Admitted {
		t.Fatal("rate didn't recover after low latency samples")
	}
	checkAllowed(t, q, "c", true)
}

func TestDepthPressure(t *testing.T) {
	ctx := t.Context()
	q := room(t, 2, 4)
	for _, token := range []string{"a", "b", "c", "d", "e", "f", "g", "h", "i"} {
		mustPoll(t, q, token)
	}
	for _, token := range []string{"a", "b"} {
		if err := q.Leave(ctx, token); err != nil {
			t.Fatal(err)
		}
	}
	if err := q.client.HSet(ctx, q.keys[bucketKey], "last", 0).Err(); err != nil {
		t.Fatal(err)
	}
	// Eight waiters for a room of two reduce a four-token burst to one.
	if s := mustPoll(t, q, "j"); s.Position != 7 {
		t.Fatalf("unexpected admission under pressure: %+v", s)
	}
	checkAllowed(t, q, "c", true)
	checkAllowed(t, q, "d", false)
}

func TestMassDisconnect(t *testing.T) {
	q := room(t, 2, 4)
	ctx := t.Context()
	var dead []redis.Z
	for i := range 260 {
		dead = append(dead, redis.Z{Member: fmt.Sprint(i)})
	}
	for _, key := range q.keys[:heartbeatKey+1] {
		if err := q.client.ZAdd(ctx, key, dead...).Err(); err != nil {
			t.Fatal(err)
		}
	}
	for range 3 {
		mustPoll(t, q, "live")
	}
	if s := mustPoll(t, q, "live"); !s.Admitted || s.Depth != 0 {
		t.Fatalf("stale clients blocked admission: %+v", s)
	}
	if n := q.client.ZCard(ctx, q.keys[activeKey]).Val(); n != 1 {
		t.Fatalf("stale admissions, got %d active leases", n)
	}
}

func TestFullRoomDefersRefill(t *testing.T) {
	q := room(t, 1, 1)
	ctx := t.Context()
	if !mustPoll(t, q, "first").Admitted {
		t.Fatal("initial slot missing")
	}
	// Simulate a long interval at capacity. Polling must preserve the FIFO
	// and the next lease must go to the oldest waiter when a slot opens.
	if err := q.client.HSet(ctx, q.keys[bucketKey], "last", 0).Err(); err != nil {
		t.Fatal(err)
	}
	if s := mustPoll(t, q, "second"); s.Position != 1 {
		t.Fatal(s)
	}
	if s := mustPoll(t, q, "first"); !s.Admitted || s.Depth != 1 {
		t.Fatal(s)
	}
	if v, err := q.client.HGet(ctx, q.keys[bucketKey], "last").Int64(); err != nil || v != 0 {
		t.Fatalf("rewrote full bucket: %d %v", v, err)
	}
	if err := q.Leave(ctx, "first"); err != nil {
		t.Fatal(err)
	}
	if s := mustPoll(t, q, "third"); s.Position != 1 {
		t.Fatal(s)
	}
	checkAllowed(t, q, "second", true)
	checkAllowed(t, q, "third", false)
}

func TestAdaptivePollAndPopulation(t *testing.T) {
	const size = 1100
	q := room(t, size, 1000)
	ctx := t.Context()
	if s := mustPoll(t, q, "first"); s.RetryMs != 5000 {
		t.Fatal(s)
	}
	now, err := q.client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	future := float64(now.Add(20 * time.Second).UnixMilli())
	var active, waiting, beats []redis.Z
	for i := 1; i < size; i++ {
		active = append(active, redis.Z{Member: fmt.Sprint("a", i), Score: future})
	}
	for i := 1; i <= 11000; i++ {
		member := fmt.Sprint("w", i)
		waiting = append(waiting, redis.Z{Member: member, Score: float64(i)})
		beats = append(beats, redis.Z{Member: member, Score: future})
	}
	pipe := q.client.Pipeline()
	pipe.ZAdd(ctx, q.keys[activeKey], active...)
	pipe.ZAdd(ctx, q.keys[waitingKey], waiting...)
	pipe.ZAdd(ctx, q.keys[heartbeatKey], beats...)
	pipe.HSet(ctx, q.keys[bucketKey], "sequence", 11001)
	if _, err := pipe.Exec(ctx); err != nil {
		t.Fatal(err)
	}
	if s := mustPoll(t, q, "first"); !s.Admitted || s.RetryMs <= 5000 {
		t.Fatal(s)
	}
	if s := mustPoll(t, q, "w1"); s.Position != 1 || s.RetryMs > 4000 {
		t.Fatal(s)
	}
	if s := mustPoll(t, q, "last"); s.Position != 11001 || s.RetryMs != 12000 {
		t.Fatal(s)
	}
	for _, key := range []int{heartbeatKey, activeKey} {
		if err := q.client.ZAdd(ctx, q.keys[key], redis.Z{Member: "stale", Score: 0}).Err(); err != nil {
			t.Fatal(err)
		}
	}
	wait, live, err := q.Population(ctx)
	if err != nil || wait != 11001 || live != size {
		t.Fatalf("population = %d waiting, %d active, %v", wait, live, err)
	}
}

func TestLongLease(t *testing.T) {
	q := room(t, 100, 20)
	if q.SetLease(19*time.Second) == nil || q.SetLease(121*time.Second) == nil {
		t.Fatal("accepted an invalid lease")
	}
	if err := q.SetLease(120 * time.Second); err != nil {
		t.Fatal(err)
	}
	now, err := q.client.Time(t.Context()).Result()
	if err != nil {
		t.Fatal(err)
	}
	if s := mustPoll(t, q, "customer"); !s.Admitted || s.RetryMs != 5000 {
		t.Fatal(s)
	}
	until, err := q.client.ZScore(t.Context(), q.keys[activeKey], "customer").Result()
	if err != nil || int64(until) < now.Add(2*time.Minute).UnixMilli() {
		t.Fatal("short lease", until, err)
	}
	if idle, err := q.client.TTL(t.Context(), q.keys[activeKey]).Result(); err != nil || idle <= 2*time.Minute {
		t.Fatal("idle timeout shorter than the lease", idle, err)
	}
}
