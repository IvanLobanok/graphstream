// Package window maintains step buckets and rolling host aggregates.
package window

import "github.com/IvanLobanok/graphstream/internal/event"

type Features [9]float64
type Row struct {
	Host  uint32
	F     Features
	Label bool
}
type role struct {
	host, peer uint32
	outgoing   bool
}
type counts struct{ n, failed, labels, sent, received uint64 }
type host struct {
	counts
	in, out, newIn, newOut, incoming uint64
}
type contribution struct {
	counts
	first bool
}
type State struct {
	buckets []map[role]contribution
	active  map[role]uint64
	seen    map[role]bool
	nodes   map[uint32]*host
	hist    *history
	cur     int
}

func New(steps int) *State {
	s := &State{buckets: make([]map[role]contribution, steps), active: make(map[role]uint64), seen: make(map[role]bool), nodes: make(map[uint32]*host)}
	for i := range s.buckets {
		s.buckets[i] = make(map[role]contribution)
	}
	return s
}
func (c *counts) add(d counts) {
	c.n += d.n
	c.failed += d.failed
	c.labels += d.labels
	c.sent += d.sent
	c.received += d.received
}
func (c *counts) sub(d counts) {
	c.n -= d.n
	c.failed -= d.failed
	c.labels -= d.labels
	c.sent -= d.sent
	c.received -= d.received
}
func (s *State) Add(e event.Event, out bool) {
	k := role{e.Src, e.Dst, true}
	d := counts{n: 1, sent: e.FwdBytes, received: e.BwdBytes}
	if out {
		if e.Failed {
			d.failed = 1
		}
		d.labels = uint64(e.Label)
	} else {
		k = role{e.Dst, e.Src, false}
		d.sent, d.received = d.received, d.sent
	}
	if s.hist != nil {
		s.touch(k, e.TsMs)
	}
	n := s.nodes[k.host]
	if n == nil {
		n = &host{}
		s.nodes[k.host] = n
	}
	b := s.buckets[s.cur]
	v := b[k]
	if !s.seen[k] {
		s.seen[k] = true
		v.first = true
		if out {
			n.newOut++
		} else {
			n.newIn++
		}
	}
	if s.active[k] == 0 {
		if out {
			n.out++
		} else {
			n.in++
		}
	}
	s.active[k]++
	v.add(d)
	b[k] = v
	n.add(d)
	// Keep directional event counts independently of neighbour counts.
	if !out {
		n.incoming++
	}
}
func (s *State) Rows() []Row {
	rows := make([]Row, 0, len(s.nodes))
	for id, n := range s.nodes {
		out := n.n - n.incoming
		var ratio float64
		if out > 0 {
			ratio = float64(n.failed) / float64(out)
		}
		rows = append(rows, Row{id, Features{float64(out), float64(n.incoming), float64(n.out), float64(n.in), float64(n.newOut), float64(n.newIn), ratio, float64(n.sent), float64(n.received)}, n.labels > 0})
	}
	return rows
}

// Advance expires the oldest bucket before the next step receives events.
func (s *State) Advance() {
	s.cur = (s.cur + 1) % len(s.buckets)
	b := s.buckets[s.cur]
	for k, v := range b {
		s.remove(k, v)
	}
	clear(b)
}
