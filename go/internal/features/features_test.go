package features_test

import (
	"bytes"
	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/features"
	"github.com/IvanLobanok/graphstream/internal/graph"
	"testing"
)

func TestGolden(t *testing.T) {
	var names event.Names
	a, b, c := names.Intern("A"), names.Intern("B"), names.Intern("C")
	var g graph.Graph
	for _, f := range []event.Flow{
		{Src: a, Dst: b, FwdBytes: 10, BwdBytes: 4, Failed: true}, {Src: a, Dst: b, FwdBytes: 1, BwdBytes: 2},
		{Src: b, Dst: a, FwdBytes: 3, BwdBytes: 5}, {Src: a, Dst: a, FwdBytes: 7, BwdBytes: 11},
		{Src: a, Dst: c, FwdBytes: 2},
	} {
		if err := g.AddEvent(f); err != nil {
			t.Fatal(err)
		}
	}
	// A sends 10+1+7+2 forward and 5+11 backward bytes, receives 4+2+11+3+7.
	// Its self-loop contributes once to each role. C is destination-only.
	want := "host,out_deg,in_deg,uniq_out,uniq_in,new_out,new_in,failed_ratio_out,bytes_out,bytes_in\n" +
		"A,4,2,3,2,3,2,0.25,36,27\nB,1,2,1,1,1,1,0,9,16\nC,0,1,0,1,0,1,0,0,2\n"
	var out bytes.Buffer
	if err := features.Write(&out, &g, &names); err != nil {
		t.Fatal(err)
	}
	if out.String() != want {
		t.Fatalf("got\n%s\nwant\n%s", out.String(), want)
	}
	if e := g.Nodes[a].Out[b]; e.Connections != 2 || e.ForwardBytes != 11 || e.BackwardBytes != 6 || e.Failures != 1 || g.Nodes[b].In[a] != e {
		t.Fatal(e)
	}
}
