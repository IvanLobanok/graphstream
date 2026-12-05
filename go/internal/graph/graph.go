// Package graph maintains cumulative directed host and neighbour statistics.
package graph

import (
	"fmt"
	"github.com/IvanLobanok/graphstream/internal/event"
	"math"
)

type Totals struct{ Connections, ForwardBytes, BackwardBytes, Failures uint64 }

func (t *Totals) add(f event.Flow) {
	t.Connections++
	t.ForwardBytes += f.FwdBytes
	t.BackwardBytes += f.BwdBytes
	if f.Failed {
		t.Failures++
	}
}

type Node struct {
	Out, In        map[uint32]*Totals
	Sent, Received Totals
}

type Graph struct{ Nodes map[uint32]*Node }

func (g *Graph) node(id uint32) *Node {
	if n := g.Nodes[id]; n != nil {
		return n
	}
	n := &Node{Out: make(map[uint32]*Totals), In: make(map[uint32]*Totals)}
	g.Nodes[id] = n
	return n
}

func (t Totals) fits(f event.Flow) bool {
	return t.Connections < math.MaxUint64 && f.FwdBytes <= math.MaxUint64-t.ForwardBytes && f.BwdBytes <= math.MaxUint64-t.BackwardBytes
}

func (g *Graph) AddEvent(f event.Flow) error {
	// Each edge is a subset of its source and destination totals.
	if n := g.Nodes[f.Src]; n != nil && !n.Sent.fits(f) {
		return fmt.Errorf("outgoing counter overflow for host %d", f.Src)
	}
	if n := g.Nodes[f.Dst]; n != nil && !n.Received.fits(f) {
		return fmt.Errorf("incoming counter overflow for host %d", f.Dst)
	}
	if g.Nodes == nil {
		g.Nodes = make(map[uint32]*Node)
	}
	src, dst := g.node(f.Src), g.node(f.Dst)
	edge := src.Out[f.Dst]
	if edge == nil {
		edge = &Totals{}
		src.Out[f.Dst] = edge
		dst.In[f.Src] = edge
	}
	edge.add(f)
	src.Sent.add(f)
	dst.Received.add(f)
	return nil
}
