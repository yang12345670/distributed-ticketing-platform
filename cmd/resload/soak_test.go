package main

import (
	"testing"
	"ticketing/internal/roomload"
)

func TestSoakRequiresEveryWindow(t *testing.T) {
	const n = 612000
	room := roomload.Report{Pass: true}
	room.Samples = make([]roomload.Snapshot, 126)
	r := soakReport{Attempts: n, Created: n, Seconds: 120, Rate: 5100, MinimumRPS: 5000, CreatedRPS: 5100, ElapsedSeconds: 120, Inventory: 100000, Room: room,
		Audit:   soakAudit{Orders: n, Expired: n, Seats: 100096, Events: 2 * n, Receipts: 2 * n, Projections: n},
		Windows: []soakWindow{{Seconds: 60, CompletedRPS: 5100}, {StartSecond: 60, Seconds: 60, CompletedRPS: 5100}}}
	r.assess()
	if !r.MeetsTarget {
		t.Fatal("complete result rejected")
	}
	r.Windows[0].CompletedRPS = 4999.99
	r.assess()
	if r.MeetsTarget {
		t.Fatal("average masked a slow minute")
	}
	r.Windows[0].CompletedRPS = 5100
	r.Windows[1].ScheduledP99ms = 100
	r.assess()
	if r.MeetsTarget {
		t.Fatal("late scheduler masked a slow minute")
	}
	r.Windows[1].ScheduledP99ms = 1
	r.Audit.Receipts--
	r.assess()
	if r.Valid || r.MeetsTarget {
		t.Fatal("missing receipt accepted")
	}
}
func TestSoakPercentiles(t *testing.T) {
	xs := make([]int32, 100)
	for i := range xs {
		xs[i] = int32((100 - i) * 1000)
	}
	if pctl(xs, 99) != 99 || pctl(xs, 50) != 50 {
		t.Fatal("nearest rank percentiles")
	}
}
