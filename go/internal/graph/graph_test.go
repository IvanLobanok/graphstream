package graph_test

import (
	"fmt"
	"math"
	"testing"

	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/graph"
)

func ExampleGraph_AddEvent() {
	var g graph.Graph
	if err := g.AddEvent(event.Flow{Src: 1, Dst: 2, FwdBytes: 40}); err != nil {
		panic(err)
	}
	fmt.Println(g.Nodes[1].Out[2].ForwardBytes)
	// Output: 40
}

func TestOverflowPreservesState(t *testing.T) {
	var g graph.Graph
	if err := g.AddEvent(event.Flow{Src: 0, Dst: 1, FwdBytes: math.MaxUint64}); err != nil {
		t.Fatal(err)
	}
	if err := g.AddEvent(event.Flow{Src: 2, Dst: 1, FwdBytes: 1}); err == nil {
		t.Fatal("expected overflow")
	}
	if len(g.Nodes) != 2 || g.Nodes[1].Received.Connections != 1 {
		t.Fatal("partially added event")
	}
}
