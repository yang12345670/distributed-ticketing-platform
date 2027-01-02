package roomload

import "testing"

func TestLiveRoom(t *testing.T) {
	good := Snapshot{Waiting: 99900, Heartbeats: 99900, LiveWaiting: 99900, Active: 100, LiveActive: 100, Sequence: 100000}
	if !good.valid(100000, 100) {
		t.Fatal("valid full room rejected")
	}
	for name, change := range map[string]func(*Snapshot){
		"rejoin":                    func(s *Snapshot) { s.Sequence++ },
		"expired admission":         func(s *Snapshot) { s.LiveActive-- },
		"expired waiting heartbeat": func(s *Snapshot) { s.LiveWaiting-- },
		"missing wait record":       func(s *Snapshot) { s.Waiting-- },
		"extra heartbeat":           func(s *Snapshot) { s.Heartbeats++ },
		"cap exceeded":              func(s *Snapshot) { s.Active++; s.LiveActive++; s.Waiting--; s.Heartbeats--; s.LiveWaiting-- },
	} {
		s := good
		change(&s)
		if s.valid(100000, 100) {
			t.Errorf("undetected %s", name)
		}
	}
}

func TestNearestRank(t *testing.T) {
	values := make([]int64, 100)
	for i := range values {
		values[i] = int64(100 - i)
	}
	got := summarize(values)
	want := timing{Requests: 100, P50us: 50, P95us: 95, P99us: 99, MaxUs: 100}
	if got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}

func TestHistogramMatchesNearestRank(t *testing.T) {
	var d distribution
	var values []int64
	for i := range 5012 {
		v := int64((i * 31) % 158)
		d.add(v)
		values = append(values, v)
	}
	if got, want := d.summary(), summarize(values); got != want {
		t.Fatalf("got %+v, want %+v", got, want)
	}
}
