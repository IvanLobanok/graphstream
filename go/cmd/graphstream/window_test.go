package main

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestWindowRun(t *testing.T) {
	d := t.TempDir()
	input := filepath.Join(d, "in")
	man := filepath.Join(d, "manifest")
	cfg := filepath.Join(d, "conf")
	write := func(p, s string) {
		t.Helper()
		if err := os.WriteFile(p, []byte(s), 0600); err != nil {
			t.Fatal(err)
		}
	}
	write(input, "ts_ms,src,dst,sport,dport,proto,duration_us,fwd_pkts,bwd_pkts,fwd_bytes,bwd_bytes,syn_flag,rst_flag,ack_flag,failed,label_bin,attack_type,day\n12,10.0.0.1,10.0.0.2,1,2,6,1,1,0,10,0,1,0,0,1,1,A,2017-07-03\n")
	write(man, `{"t0":0,"mode":"within_day_chrono","blocks":[{"start_ms":0,"end_ms":40,"split":"train"}]}`)
	write(cfg, fmt.Sprintf("input: %s\nmanifest: %s\nout: %s\nwindow_ms: 20\nstep_ms: 10\nexport_features: true\n", input, man, d))
	if err := run(context.Background(), []string{"bench", "--config", cfg}, io.Discard); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(filepath.Join(d, "predictions.csv"))
	if err != nil || strings.Count(string(b), "\n") != 5 {
		t.Fatal(string(b), err)
	}
}
