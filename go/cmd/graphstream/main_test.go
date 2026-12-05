package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func TestFeaturesCommand(t *testing.T) {
	dir := t.TempDir()
	input, output := filepath.Join(dir, "in"), filepath.Join(dir, "out")
	config := filepath.Join(dir, "config.yaml")
	if err := os.WriteFile(config, []byte("mode: scaled\nspeed: 100\nlog_limit: 0\n"), 0600); err != nil {
		t.Fatal(err)
	}
	args := []string{"features", "--input", input, "--out", output, "--config", config, "--mode", "fast"}
	header := "ts_ms,src,dst,sport,dport,proto,duration_us,fwd_pkts,bwd_pkts,fwd_bytes,bwd_bytes,syn_flag,rst_flag,ack_flag,failed,label_bin,attack_type,day\n"
	row := ",10.0.0.1,10.0.0.2,1,2,6,1,2,1,2,1,1,0,0,0,0,BENIGN,2017-07-03\n"
	write := func(data string) {
		t.Helper()
		if err := os.WriteFile(input, []byte(data), 0600); err != nil {
			t.Fatal(err)
		}
	}
	var logs bytes.Buffer
	write(header + "invalid\n1" + row)
	if err := run(context.Background(), args, &logs); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), "accepted=1 rejected=1 hosts=2") || strings.Contains(logs.String(), "line 2") {
		t.Fatal(logs.String())
	}
	first, err := os.ReadFile(output)
	if err != nil {
		t.Fatal(err)
	}
	write(header + "2" + row + "1" + row)
	if err := run(context.Background(), args, &logs); err == nil {
		t.Fatal("accepted decreasing timestamps")
	}
	second, err := os.ReadFile(output)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatal(err, "output changed after failure")
	}
	write(header + "1" + strings.Replace(row, ",0,0,BENIGN,", ",0,1,ATTACK,", 1))
	if err := run(context.Background(), args, &logs); err != nil {
		t.Fatal(err)
	}
	second, err = os.ReadFile(output)
	if err != nil || !bytes.Equal(first, second) {
		t.Fatal(err, "labels changed features")
	}
}
