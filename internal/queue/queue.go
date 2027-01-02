// Package queue implements a single-event waiting room shared by all API replicas.
// Clients join and renew by polling with their validated session token. Poll grants
// admission to the oldest live waiters, even when a newer client polls.
// A reservation must first pass Allowed. Payments for existing reservations
// do not need admission.
//
// The maximum active population is a hard ceiling. A token bucket controls the
// rate of new admissions under that ceiling. All replicas should use the same
// limits. Redis server time avoids clock skew between API instances.
package queue

import (
	"context"
	_ "embed"
	"errors"
	"time"

	"github.com/redis/go-redis/v9"
)

// Redis key order matches the arguments to poll.lua.
const (
	waitingKey = iota
	heartbeatKey
	activeKey
	bucketKey
	latencyKey
)

type Queue struct {
	client        *redis.Client
	keys          []string
	maxActive     int
	ratePerSecond int
	leaseMS       int64
}

// Status reports the number of clients waiting, excluding admitted clients.
// Position is one-based for waiters and zero for admitted clients.
type Status struct {
	Admitted bool `json:"admitted"`
	Position int  `json:"position"`
	Depth    int  `json:"depth"`
	RetryMs  int  `json:"retryMs"`
}

func New(client *redis.Client) *Queue {
	return NewWithLimits(client, 0, 0)
}

// NewWithLimits uses defaults of 100 active leases and 20 admissions per
// second for nonpositive values. The initial burst is one second of traffic.
func NewWithLimits(client *redis.Client, maxActive, ratePerSecond int) *Queue {
	if maxActive <= 0 {
		maxActive = 100
	}
	if ratePerSecond <= 0 {
		ratePerSecond = 20
	}
	const prefix = "ticket:queue:{room}:"
	return &Queue{
		client:        client,
		maxActive:     maxActive,
		ratePerSecond: ratePerSecond,
		leaseMS:       20000,
		keys: []string{
			waitingKey:   prefix + "waiting",
			heartbeatKey: prefix + "heartbeat",
			activeKey:    prefix + "active",
			bucketKey:    prefix + "bucket",
			latencyKey:   prefix + "latency",
		},
	}
}

// SetLease sets the admission lifetime before the first request. Every
// replica must agree. Idle keys always outlive the longest lease.
func (q *Queue) SetLease(d time.Duration) error {
	if d < 20*time.Second || d > 120*time.Second {
		return errors.New("QUEUE_LEASE_SECONDS must be between 20 and 120")
	}
	q.leaseMS = d.Milliseconds()
	return nil
}

//go:embed poll.lua
var pollLua string

var poll = redis.NewScript(pollLua)

// Poll joins the FIFO or renews an existing lease. A waiter can miss up to
// 45 seconds of heartbeats. By default admission lasts 20 seconds from issue or renewal.
func (q *Queue) Poll(ctx context.Context, token string) (Status, error) {
	if token == "" {
		return Status{}, errors.New("missing queue token")
	}
	v, err := poll.Run(ctx, q.client, q.keys, token, q.maxActive, q.ratePerSecond, q.leaseMS).Int64Slice()
	if err != nil {
		return Status{}, err
	}
	return Status{Admitted: v[0] == 1, Position: int(v[1]), Depth: int(v[2]), RetryMs: int(v[3])}, nil
}

var allowed = redis.NewScript(`
local expiry = redis.call('ZSCORE', KEYS[1], ARGV[1])
if not expiry then return 0 end
local t = redis.call('TIME')
if tonumber(expiry) <= t[1]*1000 + math.floor(t[2]/1000) then return 0 end
return 1
`)

// Allowed checks a live lease without renewing it. On error callers must
// reject the reservation rather than letting it bypass the room.
func (q *Queue) Allowed(ctx context.Context, token string) (bool, error) {
	result, err := allowed.Run(ctx, q.client, []string{q.keys[activeKey]}, token).Int()
	return result == 1, err
}

var leave = redis.NewScript(`
for _,key in ipairs(KEYS) do redis.call('ZREM', key, ARGV[1]) end
return 1
`)

// Leave immediately releases a waiting position or admission. It is idempotent.
func (q *Queue) Leave(ctx context.Context, token string) error {
	return leave.Run(ctx, q.client, q.keys[:activeKey+1], token).Err()
}

var observe = redis.NewScript(`
local sample = tonumber(ARGV[1])
local previous = redis.call('GET', KEYS[1])
if previous then sample = 0.8*tonumber(previous) + 0.2*sample end
redis.call('SET', KEYS[1], sample, 'EX', 15)
return 1
`)

// Observe records end-to-end reservation latency, excluding waiting time.
// A shared exponential moving average forgets old spikes and expires after
// 15 seconds without new samples to allow recovery from a stalled backend.
func (q *Queue) Observe(ctx context.Context, latency time.Duration) error {
	if latency < 0 {
		return errors.New("negative reservation latency")
	}
	return observe.Run(ctx, q.client, []string{q.keys[latencyKey]}, float64(latency)/float64(time.Millisecond)).Err()
}

// Population returns live heartbeats and leases at a single Redis timestamp,
// excluding abandoned entries that the next poll has yet to sweep.
func (q *Queue) Population(ctx context.Context) (waiting, active int64, err error) {
	counts, err := population.Run(ctx, q.client, []string{q.keys[heartbeatKey], q.keys[activeKey]}).Int64Slice()
	if err != nil {
		return 0, 0, err
	}
	return counts[0], counts[1], nil
}

var population = redis.NewScript(`
local t=redis.call('TIME')
local bound='('..(t[1]*1000+math.floor(t[2]/1000))
return {redis.call('ZCOUNT',KEYS[1],bound,'+inf'),redis.call('ZCOUNT',KEYS[2],bound,'+inf')}`)
