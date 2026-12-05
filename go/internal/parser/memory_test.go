package parser

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"testing"
)

// TestParserHeap runs in an isolated process for each requested input size.
// Generation finishes and its buffered writer is released before measurement.
func TestParserHeap(t *testing.T) {
	size := os.Getenv("GRAPHSTREAM_MEMORY_ROWS")
	if size == "" {
		t.Skip("run make parser-memory")
	}
	n, err := strconv.Atoi(size)
	if err != nil || n < 1 {
		t.Fatal("invalid row count")
	}
	path := filepath.Join(t.TempDir(), "flows.csv")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	if _, err := fmt.Fprintln(w, schema); err != nil {
		t.Fatal(err)
	}
	rows := make([]string, 200)
	for i := range rows {
		rows[i] = fmt.Sprintf("1499082958000,10.0.0.%d,10.0.0.%d,123,80,6,12,1,2,31,43,1,0,1,0,0,BENIGN,2017-07-03\n", i+1, (i+1)%200+1)
	}
	for i := 0; i < n; i++ {
		if _, err := w.WriteString(rows[i%len(rows)]); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	f, err = os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := f.Close(); err != nil {
			t.Error(err)
		}
	}()
	r, err := New(f, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	runtime.GC()
	var m runtime.MemStats
	var peak uint64
	for i := 0; i < n; i++ {
		if _, err := r.Next(context.Background()); err != nil {
			t.Fatal(err)
		}
		if (i+1)%1000 == 0 || i+1 == n {
			runtime.ReadMemStats(&m)
			peak = max(peak, m.HeapAlloc)
		}
	}
	if _, err := r.Next(context.Background()); err != io.EOF {
		t.Fatal(err)
	}
	if r.Invalid != 0 || r.Valid != int64(n) || r.Hosts.Len() != 200 {
		t.Fatal("unexpected input population")
	}
	runtime.GC()
	runtime.ReadMemStats(&m)
	runtime.KeepAlive(r)
	stat, err := f.Stat()
	if err != nil {
		t.Fatal(err)
	}
	summary := map[string]any{"rows": n, "file_bytes": stat.Size(), "hosts": 200, "sample_every_rows": 1000,
		"sampled_peak_heap_bytes": peak, "end_live_heap_bytes": m.HeapAlloc, "go": runtime.Version()}
	b, err := json.Marshal(summary)
	if err != nil {
		t.Fatal(err)
	}
	t.Log(string(b))
}
