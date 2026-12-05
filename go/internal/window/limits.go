package window

import "container/list"

// Limits bound the retained host and neighbour histories owned by one shard.
type Limits struct {
	Hosts, Neighbours int
	IdleMs            int64
}
type recentHost struct {
	id         uint32
	ts         int64
	neighbours *list.List
	entries    map[role]*list.Element
}
type history struct {
	limits               Limits
	order                list.List
	hosts                map[uint32]*list.Element
	hostsLost, edgesLost int64
}

func (s *State) SetLimits(l Limits) {
	if l.Hosts > 0 || l.Neighbours > 0 || l.IdleMs > 0 {
		s.hist = &history{limits: l, hosts: make(map[uint32]*list.Element)}
	}
}
func (s *State) Evictions() (int64, int64) {
	if s.hist == nil {
		return 0, 0
	}
	return s.hist.hostsLost, s.hist.edgesLost
}
func (s *State) remove(k role, v contribution) {
	n := s.nodes[k.host]
	n.sub(v.counts)
	if !k.outgoing {
		n.incoming -= v.n
	}
	s.active[k] -= v.n
	if s.active[k] == 0 {
		delete(s.active, k)
		if k.outgoing {
			n.out--
		} else {
			n.in--
		}
	}
	if v.first {
		if k.outgoing {
			n.newOut--
		} else {
			n.newIn--
		}
	}
	if n.n == 0 {
		delete(s.nodes, k.host)
	}
}
func (s *State) forget(k role) {
	for _, b := range s.buckets {
		if v, ok := b[k]; ok {
			s.remove(k, v)
			delete(b, k)
		}
	}
	delete(s.seen, k)
	s.hist.edgesLost++
}
func (s *State) evictHost(el *list.Element) {
	h := s.hist
	v := el.Value.(*recentHost)
	for k := range v.entries {
		s.forget(k)
	}
	delete(h.hosts, v.id)
	h.order.Remove(el)
	h.hostsLost++
}
func (s *State) touch(k role, ts int64) {
	h := s.hist
	for h.limits.IdleMs > 0 && h.order.Len() > 0 && ts-h.order.Front().Value.(*recentHost).ts > h.limits.IdleMs {
		s.evictHost(h.order.Front())
	}
	el := h.hosts[k.host]
	if el == nil {
		if h.limits.Hosts > 0 && len(h.hosts) >= h.limits.Hosts {
			s.evictHost(h.order.Front())
		}
		el = h.order.PushBack(&recentHost{id: k.host, neighbours: list.New(), entries: make(map[role]*list.Element)})
		h.hosts[k.host] = el
	}
	h.order.MoveToBack(el)
	v := el.Value.(*recentHost)
	v.ts = ts
	if old := v.entries[k]; old != nil {
		v.neighbours.MoveToBack(old)
		return
	}
	if h.limits.Neighbours > 0 && len(v.entries) >= h.limits.Neighbours {
		old := v.neighbours.Front()
		other := old.Value.(role)
		s.forget(other)
		delete(v.entries, other)
		v.neighbours.Remove(old)
	}
	v.entries[k] = v.neighbours.PushBack(k)
}
