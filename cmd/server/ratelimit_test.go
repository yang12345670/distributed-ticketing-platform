package main

import (
	"crypto/rand"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

func TestRateLimitSource(t *testing.T) {
	l, err := configureLimits(nil, nil, ":8080", "192.0.2.1/32, 2001:db8::1/128", "standard")
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		peer      string
		forwarded []string
		want      string
	}{
		{"192.0.2.2:8080", []string{"203.0.113.7"}, "192.0.2.2"},
		{"[::ffff:192.0.2.2]:8080", nil, "192.0.2.2"},
		{"[2001:db8::1]:8080", []string{"::ffff:203.0.113.7"}, "203.0.113.7"},
		{"192.0.2.1:8080", []string{"2001:db8:1::1"}, "2001:db8:1::1"},
		{"192.0.2.1:8080", nil, ""},
		{"192.0.2.1:8080", []string{"203.0.113.1, 203.0.113.2"}, ""},
		{"192.0.2.1:8080", []string{"203.0.113.1", "203.0.113.2"}, ""},
		{"192.0.2.1:8080", []string{"bad"}, ""},
		{"invalid", nil, ""},
	} {
		r := httptest.NewRequest("GET", "/", nil)
		r.RemoteAddr = tc.peer
		for _, item := range tc.forwarded {
			r.Header.Add("X-Forwarded-For", item)
		}
		got, ok := l.source(r)
		if ok != (tc.want != "") || ok && got.String() != tc.want {
			t.Errorf("peer %q forwarded %q -> %v,%v", tc.peer, tc.forwarded, got, ok)
		}
	}
	for _, raw := range []string{"0.0.0.0/0", "::/0", "192.0.2.1", "::ffff:192.0.2.0/120"} {
		if _, err := configureLimits(nil, nil, ":8080", raw, "standard"); err == nil {
			t.Errorf("invalid trusted proxy %s", raw)
		}
	}
}

func TestRateLimitStoreFailure(t *testing.T) {
	client := redis.NewClient(&redis.Options{Addr: "127.0.0.1:1"})
	client.Close()
	l, err := configureLimits(client, []byte("test"), ":8080", "", "standard")
	if err != nil {
		t.Fatal(err)
	}
	for _, pattern := range []string{"POST /api/session", "GET /api/queue", "POST /api/orders", "GET /api/orders", "GET /api/event", "POST /api/orders/{id}/pay", "POST /api/orders/{id}/cancel"} {
		r := httptest.NewRequest("GET", "/", nil)
		r.Pattern = pattern
		w := httptest.NewRecorder()
		got := l.permit(w, r, "user")
		closed := pattern == "POST /api/session" || pattern == "GET /api/queue" || pattern == "POST /api/orders"
		if got == closed || closed && w.Code != 503 {
			t.Errorf("%s allowed=%v status=%d", pattern, got, w.Code)
		}
	}
	for _, addr := range []string{":8080", "0.0.0.0:80", "[::]:8000", "example.com:80", "192.0.2.1:8080"} {
		if _, err := configureLimits(client, nil, addr, "", "benchmark"); err == nil {
			t.Errorf("accepted benchmark on %s", addr)
		}
	}
	l, err = configureLimits(client, nil, "127.0.0.1:18191", "", "benchmark")
	if err != nil {
		t.Fatal(err)
	}
	r := httptest.NewRequest("GET", "/", nil)
	r.Pattern = "GET /api/queue"
	if l.permit(httptest.NewRecorder(), r, "user") {
		t.Fatal("external traffic used benchmark profile")
	}
	r.RemoteAddr = "127.0.0.1:4000"
	if !l.permit(httptest.NewRecorder(), r, "user") {
		t.Fatal("loopback queue consumed benchmark quota")
	}
	r.Pattern = "POST /api/orders"
	if l.permit(httptest.NewRecorder(), r, "user") {
		t.Fatal("benchmark disabled session reservation limit")
	}
}

func testLimits(t *testing.T, key []byte) *requestLimits {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("set REDIS_ADDR for shared request limit tests")
	}
	client := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD"), DB: 13})
	t.Cleanup(func() { client.Close() })
	l, err := configureLimits(client, key, ":8080", "", "standard")
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestRateLimitAtomicAcrossReplicas(t *testing.T) {
	key := []byte(rand.Text())
	replicas := []*requestLimits{testLimits(t, key), testLimits(t, key)}
	l := replicas[0]
	ctx := t.Context()
	ip := l.bucket("reserve", "ip", "192.0.2.1")
	user := l.bucket("reserve", "session", "buyer")
	defer l.client.Del(ctx, user, ip)
	var success atomic.Int64
	var wg sync.WaitGroup
	for i := range 24 {
		wg.Go(func() {
			// Wide refill intervals make the contention assertion independent of CPU speed.
			reply, err := checkLimits.Run(ctx, replicas[i%2].client, []string{user, ip}, 10000, 4, 10000, 5).Int64Slice()
			if err != nil {
				t.Error(err)
				return
			}
			if reply[0] == 0 {
				success.Add(1)
			}
		})
	}
	wg.Wait()
	if success.Load() != 4 {
		t.Fatalf("%d requests admitted for one user", success.Load())
	}
	// A rejected request must leave the shared IP's last slot available.
	for i := range 2 {
		reply, err := checkLimits.Run(ctx, l.client, []string{ip}, 10000, 5).Int64Slice()
		if err != nil || reply[0] != int64(i) {
			t.Fatalf("IP request %d: %v, %v", i, reply, err)
		}
	}
	for _, k := range []string{user, ip} {
		ttl, err := l.client.PTTL(ctx, k).Result()
		if err != nil || ttl <= 0 {
			t.Fatalf("key missing TTL: %v %v", ttl, err)
		}
		if strings.Contains(k, "buyer") || strings.Contains(k, "192.0.2.1") {
			t.Error("exposed raw identity")
		}
	}
}

func TestRateLimitHTTPAndCooldown(t *testing.T) {
	key := []byte(rand.Text())
	l := testLimits(t, key)
	a := &api{key: key, limits: l}
	h := instrument(a.handler(t.TempDir()), l)
	ctx := t.Context()
	token := httpTest{t, h}.session()
	user, _, _ := strings.Cut(token, ".")
	bucket := l.bucket("reserve", "session", user)
	ip := l.bucket("reserve", "ip", "192.0.2.1")
	defer l.client.Del(ctx, bucket, ip, l.bucket("issue", "ip", "192.0.2.1"))
	send := func(peer, key string) *httptest.ResponseRecorder {
		// Invalid payloads count too. No database is needed for this test.
		r := httptest.NewRequest("POST", "/api/orders", strings.NewReader("{}"))
		r.Header.Set("Authorization", "Bearer "+token)
		r.Header.Set("Idempotency-Key", key)
		r.Header.Set("X-Forwarded-For", rand.Text())
		r.RemoteAddr = peer
		w := httptest.NewRecorder()
		h.ServeHTTP(w, r)
		return w
	}
	for range 4 {
		if w := send("192.0.2.1:1234", "same"); w.Code != 400 {
			t.Fatalf("status %d", w.Code)
		}
	}
	for _, delay := range []string{"1", "1", "15"} {
		w := send("192.0.2.2:1234", rand.Text())
		if w.Code != 429 || w.Header().Get("Retry-After") != delay {
			t.Fatalf("expected %ss, got %d %v", delay, w.Code, w.Header())
		}
	}
	deadline, err := l.client.HGet(ctx, bucket, "blocked").Int64()
	if err != nil {
		t.Fatal(err)
	}
	if w := send("192.0.2.1:1234", "same"); w.Code != 429 {
		t.Fatal("cooldown not enforced")
	}
	if got, err := l.client.HGet(ctx, bucket, "blocked").Int64(); err != nil || got != deadline {
		t.Fatal("attempt during cooldown changed deadline")
	}
	scrape := httptest.NewRecorder()
	h.ServeHTTP(scrape, httptest.NewRequest("GET", "/metrics", nil))
	metrics := scrape.Body.String()
	if strings.Contains(metrics, user) || strings.Contains(metrics, "192.0.2.1") {
		t.Fatal("identity leaked in metrics")
	}
	for _, sample := range []string{
		`ticketing_rate_limit_decisions_total{operation="reserve",outcome="cooldown",scope="session"} 2`,
		`ticketing_rate_limit_decisions_total{operation="reserve",outcome="limited",scope="session"} 2`,
		`ticketing_http_requests_total{code="429",method="POST",route="/api/orders"} 4`,
	} {
		if !strings.Contains(metrics, sample) {
			t.Errorf("missing %s", sample)
		}
	}
	// Advance expiry without sleeping or changing the server clock.
	if err := l.client.PExpire(ctx, bucket, -time.Millisecond).Err(); err != nil {
		t.Fatal(err)
	}
	if w := send("192.0.2.1:1234", "same"); w.Code != 400 {
		t.Fatal("cooldown never cleared")
	}
}

func TestRateLimitIPWithRotatingSessions(t *testing.T) {
	key := []byte(rand.Text())
	l := testLimits(t, key)
	ctx := t.Context()
	ip := l.bucket("reserve", "ip", "2001:db8:1::")
	defer l.client.Del(ctx, ip)
	// Fill the address bucket in advance. Rotating IPv6 suffixes, bearer IDs
	// and untrusted proxy headers must not allocate another session bucket.
	now, err := l.client.Time(ctx).Result()
	if err != nil {
		t.Fatal(err)
	}
	if err := l.client.HSet(ctx, ip, "next", now.Add(time.Minute).UnixMilli()).Err(); err != nil {
		t.Fatal(err)
	}
	for _, peer := range []string{"[2001:db8:1::1]:80", "[2001:db8:1::2]:81"} {
		id := rand.Text()
		r := httptest.NewRequest("POST", "/api/orders", nil)
		r.Pattern = "POST /api/orders"
		r.RemoteAddr = peer
		r.Header.Set("X-Forwarded-For", "198.51.100.7")
		w := httptest.NewRecorder()
		if l.permit(w, r, id) || w.Code != 429 {
			t.Fatal("evaded IP budget")
		}
		count, err := l.client.Exists(ctx, l.bucket("reserve", "session", id)).Result()
		if err != nil || count != 0 {
			t.Fatalf("rejected session consumed quota: %d,%v", count, err)
		}
	}
}
