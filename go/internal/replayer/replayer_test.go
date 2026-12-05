package replayer

import (
	"context"
	"errors"
	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/parser"
	"strings"
	"testing"
	"time"
)

func stream(t *testing.T, times ...string) *parser.Reader {
	t.Helper()
	data := "ts_ms,src,dst,sport,dport,proto,duration_us,fwd_pkts,bwd_pkts,fwd_bytes,bwd_bytes,syn_flag,rst_flag,ack_flag,failed,label_bin,attack_type,day\n"
	for _, ts := range times {
		data += ts + ",10.0.0.1,10.0.0.2,1,2,6,0,1,0,4,0,1,0,0,1,0,BENIGN,2017-07-03\n"
	}
	r, err := parser.New(strings.NewReader(data), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func TestScaled(t *testing.T) {
	for _, speed := range []int{1, 10, 100} {
		r := stream(t, "1000", "1000", "1020")
		start := time.Now()
		var emitted int
		err := Run(context.Background(), r, Config{Mode: "scaled", Speed: speed}, func(event.Event) error { emitted++; return nil })
		if err != nil || emitted != 3 || time.Since(start) < 20*time.Millisecond/time.Duration(speed) {
			t.Fatal(speed, emitted, err)
		}
	}
}

func TestCancelWait(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	var emitted int
	err := Run(ctx, stream(t, "0", "3600000"), Config{Mode: "scaled", Speed: 1}, func(event.Event) error { emitted++; return nil })
	if !errors.Is(err, context.DeadlineExceeded) || emitted != 1 {
		t.Fatal(emitted, err)
	}
}

func TestInvalidConfig(t *testing.T) {
	for _, cfg := range []Config{{Mode: "slow", Speed: 1}, {Mode: "scaled", Speed: 0}, {Mode: "fast", Speed: 1, LogLimit: -1}} {
		if cfg.Validate() == nil {
			t.Fatal(cfg)
		}
	}
}
