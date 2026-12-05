package window

import (
	"github.com/IvanLobanok/graphstream/internal/event"
	"testing"
)

func TestExpire(t *testing.T) {
	s := New(2)
	e := event.Event{Flow: event.Flow{Src: 1, Dst: 2, FwdBytes: 10, BwdBytes: 2, Failed: true}, Label: 1}
	s.Add(e, true)
	s.Add(e, false)
	s.Advance()
	s.Add(e, true)
	s.Add(e, false)
	s.Advance()
	for _, r := range s.Rows() {
		if r.F[4] != 0 || r.F[5] != 0 {
			t.Fatal(r)
		}
		if r.Host == 1 && (r.F[0] != 1 || r.F[7] != 10 || !r.Label) {
			t.Fatal(r)
		}
	}
	s.Advance()
	if len(s.Rows()) != 0 || len(s.active) != 0 || len(s.seen) != 2 {
		t.Fatal("expiry or history")
	}
}
func TestLimits(t *testing.T) {
	s := New(2)
	s.SetLimits(Limits{Hosts: 3, Neighbours: 2, IdleMs: 5})
	for i := 0; i < 5000; i++ {
		s.Add(event.Event{Flow: event.Flow{Src: uint32(i % 8), Dst: uint32(i / 3), TsMs: int64(i)}}, true)
		if len(s.seen) > 6 || len(s.nodes) > 3 {
			t.Fatal("unbounded")
		}
		if i%3 == 0 {
			s.Advance()
		}
	}
	s.Add(event.Event{Flow: event.Flow{TsMs: 10000}}, true)
	if len(s.hist.hosts) != 1 {
		t.Fatal("idle retention")
	}
	h, n := s.Evictions()
	if h == 0 || n == 0 {
		t.Fatal("empty counters")
	}
}
func BenchmarkWindow(b *testing.B) {
	s := New(2)
	for i := 0; i < b.N; i++ {
		s.Add(event.Event{Flow: event.Flow{Src: uint32(i % 64), Dst: uint32(i % 200)}}, true)
		if i%256 == 0 {
			s.Advance()
		}
	}
}
func BenchmarkFeatures(b *testing.B) {
	s := New(2)
	for i := 0; i < 200; i++ {
		s.Add(event.Event{Flow: event.Flow{Src: uint32(i)}}, true)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		_ = s.Rows()
	}
}
