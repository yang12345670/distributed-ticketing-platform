// Package roomload exercises a dedicated waiting room over loopback HTTP.
package roomload

import (
	"container/heap"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"maps"
	"net/http"
	"net/netip"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/redis/go-redis/v9"
	"ticketing/internal/queue"
)

type user struct {
	token           string
	admitted        bool
	due             time.Time
	calls, renewals int
}
type schedule []*user

func (s schedule) Len() int           { return len(s) }
func (s schedule) Less(i, j int) bool { return s[i].due.Before(s[j].due) }
func (s schedule) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }
func (s *schedule) Push(x any)        { *s = append(*s, x.(*user)) }
func (s *schedule) Pop() any          { a := *s; v := a[len(a)-1]; *s = a[:len(a)-1]; return v }

type observation struct {
	user           *user
	started, ended time.Time
	status         queue.Status
	err            error
}
type timing struct {
	Requests                   int
	P50us, P95us, P99us, MaxUs int64
}

// Retain the exact microsecond distribution without growing a slice for
// each of the millions of heartbeats during long runs.
type distribution struct {
	count int
	bins  map[int64]int
}

func (d *distribution) add(us int64) {
	if d.bins == nil {
		d.bins = make(map[int64]int)
	}
	d.count++
	d.bins[us]++
}

func (d distribution) summary() timing {
	if d.count == 0 {
		return timing{}
	}
	keys := slices.Sorted(maps.Keys(d.bins))
	pct := func(p int) int64 {
		need := (d.count*p + 99) / 100
		for _, us := range keys {
			need -= d.bins[us]
			if need <= 0 {
				return us
			}
		}
		panic("inconsistent histogram")
	}
	return timing{d.count, pct(50), pct(95), pct(99), keys[len(keys)-1]}
}

func summarize(d []int64) timing {
	if len(d) == 0 {
		return timing{}
	}
	slices.Sort(d)
	pct := func(n int) int64 { return d[(len(d)*n-1)/100] }
	return timing{len(d), pct(50), pct(95), pct(99), pct(100)}
}

// Sample live leases, registered users and the FIFO sequence atomically.
// An expired user rejoining would increment the sequence a second time.
var audit = redis.NewScript(`
local t=redis.call('TIME')
local boundary='('..(t[1]*1000+math.floor(t[2]/1000))
return {redis.call('ZCARD',KEYS[1]),redis.call('ZCARD',KEYS[2]),
 redis.call('ZCOUNT',KEYS[2],boundary,'+inf'),redis.call('ZCARD',KEYS[3]),
 redis.call('ZCOUNT',KEYS[3],boundary,'+inf'),tonumber(redis.call('HGET',KEYS[4],'sequence') or 0)}
`)

// Snapshot samples one atomic view of the waiting room on the Redis clock.
type Snapshot struct {
	ElapsedMS                                                      int64
	Waiting, Heartbeats, LiveWaiting, Active, LiveActive, Sequence int64
}

func inspect(r *redis.Client, start time.Time) Snapshot {
	const p = "ticket:queue:{room}:"
	v, err := audit.Run(context.Background(), r, []string{p + "waiting", p + "heartbeat", p + "active", p + "bucket"}).Int64Slice()
	if err != nil {
		log.Fatal(err)
	}
	return Snapshot{time.Since(start).Milliseconds(), v[0], v[1], v[2], v[3], v[4], v[5]}
}
func (s Snapshot) valid(target int64, maxActive int64) bool {
	return s.Sequence == target && s.Active <= maxActive && s.Active > 0 && s.Active == s.LiveActive &&
		s.Waiting == s.Heartbeats && s.Heartbeats == s.LiveWaiting && s.LiveWaiting+s.LiveActive == target
}

type Report struct {
	StartUTC                                              time.Time
	Users, Workers, MaxActive                             int
	ConfiguredRampMS, ActualRampMS, HoldMS                int64
	Session, Join, Renewal, SteadyPoll, SteadyScheduleLag timing
	SteadyRPS                                             float64
	MinSteadyPollsPerUser, Errors                         int
	FirstError                                            string `json:",omitempty"`
	Samples                                               []Snapshot
	Pass                                                  bool
}

func call(c *http.Client, base, token string, out any) error {
	method, path := "GET", "/api/queue"
	if token == "" {
		method, path = "POST", "/api/session"
	}
	req, err := http.NewRequest(method, base+path, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	res, err := c.Do(req)
	if err != nil {
		return err
	}
	defer res.Body.Close()
	b, err := io.ReadAll(res.Body)
	if err != nil {
		return err
	}
	if res.StatusCode != 200 {
		return fmt.Errorf("HTTP %d", res.StatusCode)
	}
	return json.Unmarshal(b, out)
}

// Issue authentic anonymous sessions before timing queue entry. Abort if
// any session cannot be established or any identifier occurs twice.
func sessions(c *http.Client, base string, users []user, workers int) timing {
	d := make([]int64, len(users))
	var wg sync.WaitGroup
	for w := range workers {
		wg.Go(func() {
			for i := w; i < len(users); i += workers {
				var body struct{ Token string }
				start := time.Now()
				if err := call(c, base, "", &body); err != nil {
					log.Fatal("session creation: ", err)
				}
				d[i] = time.Since(start).Microseconds()
				users[i].token = body.Token
			}
		})
	}
	wg.Wait()
	seen := make(map[string]bool, len(users))
	for _, u := range users {
		id, _, ok := strings.Cut(u.token, ".")
		if !ok || id == "" || seen[id] {
			log.Fatal("missing or duplicate session identifier")
		}
		seen[id] = true
	}
	return summarize(d)
}

// Config specifies a local waiting room and its virtual users.
type Config struct {
	API, Redis                string
	Users, Workers, MaxActive int
	Ramp, Hold                time.Duration
}

// Run maintains all heartbeats throughout the hold interval. For a combined
// workload, ready receives signed tokens for currently admitted users only.
// Credentials are never serialized into the result.
func Run(cfg Config, ready chan<- []string) Report {
	api, addr, n, workers, maxActive, ramp, hold := cfg.API, cfg.Redis, cfg.Users, cfg.Workers, cfg.MaxActive, cfg.Ramp, cfg.Hold
	if n < 1 || workers < 1 || maxActive < 1 || hold < 6*time.Second || ramp < 0 {
		log.Fatal("invalid workload settings")
	}
	for _, h := range []string{api, addr} {
		ap, err := netip.ParseAddrPort(h)
		if err != nil || !ap.Addr().IsLoopback() {
			log.Fatal("use numeric loopback addresses with ports")
		}
	}
	r := redis.NewClient(&redis.Options{Addr: addr, Password: os.Getenv("REDIS_PASSWORD")})
	defer r.Close()
	if s := inspect(r, time.Now()); s.Active+s.Waiting+s.Sequence+s.Heartbeats != 0 {
		log.Fatal("use an empty waiting room")
	}
	tr := &http.Transport{MaxIdleConnsPerHost: workers, MaxConnsPerHost: workers, IdleConnTimeout: 30 * time.Second}
	defer tr.CloseIdleConnections()
	client := &http.Client{Transport: tr, Timeout: 10 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	base := "http://" + api
	result := Report{StartUTC: time.Now().UTC(), Users: n, Workers: workers, MaxActive: maxActive, ConfiguredRampMS: ramp.Milliseconds(), Pass: true}
	users := make([]user, n)
	result.Session = sessions(client, base, users, workers)
	log.Printf("Created %d distinct sessions", len(users))

	jobs := make(chan *user, workers)
	results := make(chan observation, workers)
	for range workers {
		go func() {
			for u := range jobs {
				m := observation{started: time.Now(), user: u}
				m.err = call(client, base, u.token, &m.status)
				m.ended = time.Now()
				results <- m
			}
		}()
	}
	start := time.Now()
	pending := make(schedule, n)
	for i := range users {
		users[i].due = start.Add(ramp * time.Duration(i) / time.Duration(n))
		pending[i] = &users[i]
	}
	var joins, renewals, steady, lag distribution
	var begin, end, nextSample time.Time
	sample := func() {
		s := inspect(r, begin)
		result.Samples = append(result.Samples, s)
		if !s.valid(int64(n), int64(maxActive)) {
			result.Pass = false
		}
	}
	// A single scheduler respects each server retry delay from the prior
	// response, limits open sockets and tracks delays due to client saturation.
	timer := time.NewTimer(time.Hour)
	defer timer.Stop()
	inflight := 0
	for {
		now := time.Now()
		if !end.IsZero() && !now.Before(end) {
			if inflight == 0 {
				break
			}
		} else {
			if !nextSample.IsZero() && !now.Before(nextSample) {
				sample()
				nextSample = nextSample.Add(time.Second)
			}
			for inflight < workers && len(pending) > 0 && !pending[0].due.After(now) {
				jobs <- heap.Pop(&pending).(*user)
				inflight++
			}
		}
		var wake <-chan time.Time
		if inflight < workers && len(pending) > 0 && (end.IsZero() || now.Before(end)) {
			next := pending[0].due
			if !nextSample.IsZero() && nextSample.Before(next) {
				next = nextSample
			}
			timer.Reset(time.Until(next))
			wake = timer.C
		}
		select {
		case <-wake:
			continue
		case m := <-results:
			inflight--
			u := m.user
			latency := m.ended.Sub(m.started).Microseconds()
			if u.calls == 0 {
				joins.add(latency)
			} else {
				renewals.add(latency)
			}
			if !begin.IsZero() && !m.started.Before(begin) && m.ended.Before(end) {
				steady.add(latency)
				lag.add(m.started.Sub(u.due).Microseconds())
				u.renewals++
			}
			st := m.status
			if m.err == nil && (st.RetryMs <= 0 || st.RetryMs > 60000 || (!st.Admitted && st.RetryMs > 30000) || st.Admitted != (st.Position == 0) || st.Position < 0 || st.Position > st.Depth || st.Depth > n) {
				m.err = fmt.Errorf("invalid queue response: %+v", st)
			}
			if m.err != nil {
				result.Pass = false
				result.Errors++
				if result.FirstError == "" {
					result.FirstError = m.err.Error()
				}
				st.RetryMs = 1000
			}
			u.admitted = m.err == nil && st.Admitted
			u.calls++
			u.due = m.ended.Add(time.Duration(st.RetryMs) * time.Millisecond)
			heap.Push(&pending, u)
			if joins.count == n && begin.IsZero() {
				if ready != nil {
					admitted := make([]string, 0, maxActive)
					for _, user := range users {
						if user.admitted {
							admitted = append(admitted, user.token)
						}
					}
					ready <- admitted
				}
				begin = time.Now()
				result.ActualRampMS = begin.Sub(start).Milliseconds()
				end = begin.Add(hold)
				nextSample = begin
				log.Printf("All initial requests complete; measuring for %v", hold)
			}
		}
	}
	close(jobs)
	sample()
	result.MinSteadyPollsPerUser = steady.count
	for i := range users {
		result.MinSteadyPollsPerUser = min(result.MinSteadyPollsPerUser, users[i].renewals)
	}
	result.Pass = result.Pass && result.MinSteadyPollsPerUser > 0
	result.HoldMS = hold.Milliseconds()
	result.SteadyRPS = float64(steady.count) / hold.Seconds()
	result.Join, result.Renewal = joins.summary(), renewals.summary()
	result.SteadyPoll, result.SteadyScheduleLag = steady.summary(), lag.summary()
	return result
}
