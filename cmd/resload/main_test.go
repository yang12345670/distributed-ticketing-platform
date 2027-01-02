package main

import (
	"testing"
	"time"
)

func TestSeatIDs(t *testing.T) {
	seen := make(map[string]bool, maxSeats)
	for i := range maxSeats {
		id := seatID(i, false)
		if len(id) != 4 || seen[id] {
			t.Fatalf("invalid or duplicate seat %s at %d", id, i)
		}
		seen[id] = true
	}
	if seatID(0, true) != "A1" || seatID(95, true) != "H12" || seatID(96, true) != "A1" {
		t.Fatal("incorrect hot inventory")
	}
}

func TestLatencyAndRateAccounting(t *testing.T) {
	// The final user misses the nominal end of the offered load. Include the
	// tail in the rate denominator but not in the fixed one-second buckets.
	samples := make([]sample, 20)
	for i := range samples {
		samples[i] = sample{owner: "guest", status: 200, elapsed: time.Duration(i+1) * time.Millisecond, scheduled: time.Duration(i+1) * time.Millisecond}
	}
	samples[0].status = 409
	samples[1].status = 503
	samples[19].scheduled = 250 * time.Millisecond
	samples[19].lag = 230 * time.Millisecond
	start := time.Now()
	r := result{TargetRPS: 20, Seconds: 1}
	summarize(samples, start, start.Add(1200*time.Millisecond), &r)
	if r.Created != 18 || r.Errors != 1 || r.Conflicts != 1 || r.CreatedRPS != 15 || r.CompletedPerSecond[0] != 18 || r.P95ms != 19 || r.P99ms != 20 || r.SuccessP95ms != 20 {
		t.Fatalf("bad accounting: %+v", r)
	}
}

func TestSuccessfulThroughputGate(t *testing.T) {
	r := result{Valid: true, MinimumRPS: 5000, Mode: "fresh", CompletedRPS: 5200, CreatedRPS: 4999.99, P95ms: 20, ScheduleP95ms: 21}
	if r.atTarget() {
		t.Fatal("counted conflicts or rounded throughput")
	}
	r.CreatedRPS = 5000
	if !r.atTarget() {
		t.Fatal("rejected exact target")
	}
	r.ScheduleP95ms = 100
	if r.atTarget() {
		t.Fatal("ignored dispatch delay")
	}
}
