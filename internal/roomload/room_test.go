package roomload

import "testing"

func TestLiveRoom(t *testing.T) {
	good := snapshot{Waiting: 99900, Heartbeats: 99900, LiveWaiting: 99900, Active: 100, LiveActive: 100, Sequence: 100000}
	if !good.valid(100000, 100) {
		t.Fatal("valid full room rejected")
	}
	for name, change := range map[string]func(*snapshot){
		"rejoin":                    func(s *snapshot) { s.Sequence++ },
		"expired admission":         func(s *snapshot) { s.LiveActive-- },
		"expired waiting heartbeat": func(s *snapshot) { s.LiveWaiting-- },
		"missing wait record":       func(s *snapshot) { s.Waiting-- },
		"extra heartbeat":           func(s *snapshot) { s.Heartbeats++ },
		"cap exceeded":              func(s *snapshot) { s.Active++; s.LiveActive++; s.Waiting--; s.Heartbeats--; s.LiveWaiting-- },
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
