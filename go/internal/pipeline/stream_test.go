package pipeline

import (
	"context"
	"errors"
	"fmt"
	"github.com/IvanLobanok/graphstream/internal/parser"
	"github.com/IvanLobanok/graphstream/internal/window"
	"runtime"
	"strings"
	"testing"
	"time"
)

func sample(t *testing.T) *parser.Reader {
	t.Helper()
	var b strings.Builder
	b.WriteString("ts_ms,src,dst,sport,dport,proto,duration_us,fwd_pkts,bwd_pkts,fwd_bytes,bwd_bytes,syn_flag,rst_flag,ack_flag,failed,label_bin,attack_type,day\n")
	for i := 0; i < 2000; i++ {
		fmt.Fprintf(&b, "%d,10.0.0.1,10.0.0.2,1,2,6,1,1,0,10,0,1,0,0,1,1,A,2017-07-03\n", i)
	}
	r, err := parser.New(strings.NewReader(b.String()), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}
func TestBounded(t *testing.T) {
	for _, policy := range []string{"block", "drop"} {
		c := Defaults()
		c.Step = 100
		c.Window = 200
		c.Shards = 2
		c.Queue = 2
		c.Measure = true
		c.Policy = policy
		s, err := Stream(context.Background(), sample(t), c, 0, func(i, a int64, r []window.Row) error { time.Sleep(time.Millisecond); return nil })
		if err != nil || s.Read != 2000 || s.Read != s.Dropped+s.Kept || s.MaxQueue > 2 || s.Measurement.P99Us < 1 {
			t.Fatal(s, err)
		}
		if policy == "block" && s.Dropped != 0 {
			t.Fatal(s)
		}
	}
}
func TestCancel(t *testing.T) {
	n := runtime.NumGoroutine()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	c := Defaults()
	c.Step = 4
	c.Window = 8
	c.Shards = 8
	_, err := Stream(ctx, sample(t), c, 0, func(i, a int64, r []window.Row) error { cancel(); return nil })
	if !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
	if runtime.NumGoroutine() > n {
		t.Fatal("workers remained after return")
	}
}
