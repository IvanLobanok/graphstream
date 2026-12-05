package parser

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
)

const good = "1,10.0.0.1,10.0.0.2,123,80,6,12,1,2,31,43,1,0,1,0,1,example,2017-07-03"

func TestRows(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		valid, bad int64
	}{
		{"normal", good, 1, 0}, {"missing column", strings.TrimSuffix(good, ",2017-07-03"), 0, 1},
		{"non-numeric", strings.Replace(good, ",31,", ",nan,", 1), 0, 1}, {"blank", "\n" + good, 1, 1},
		{"invalid quoting", "\"broken\n" + good, 1, 1}, {"invalid flag", strings.Replace(good, ",0,1,example", ",2,1,example", 1), 0, 1},
		{"invalid port", strings.Replace(good, ",123,", ",65536,", 1), 0, 1},
		{"invalid date", strings.Replace(good, "2017-07-03", "2017-02-31", 1), 0, 1},
		{"invalid host", strings.Replace(good, "10.0.0.2", "", 1), 0, 1},
		{"log limit", "\n\n" + good, 1, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var logs bytes.Buffer
			r, err := New(strings.NewReader(schema+"\n"+tc.body+"\n"), 1, func(s string, v ...any) { fmt.Fprintf(&logs, s+"\n", v...) })
			if err != nil {
				t.Fatal(err)
			}
			for {
				e, err := r.Next(context.Background())
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					t.Fatal(err)
				}
				if e.Label != 1 || r.Attacks.Name(e.AttackType) != "example" || e.Day != "2017-07-03" || e.FwdBytes != 31 || r.Hosts.Name(e.Src) != "10.0.0.1" {
					t.Fatal(e)
				}
			}
			if r.Valid != tc.valid || r.Invalid != tc.bad {
				t.Fatalf("accepted %d rejected %d", r.Valid, r.Invalid)
			}
			if tc.bad > 0 && (!strings.Contains(logs.String(), "line 2:") || strings.Count(logs.String(), "\n") != 1) {
				t.Fatal(logs.String())
			}
			if tc.valid == 0 && r.Hosts.Len() != 0 {
				t.Fatal("invalid record grew name table")
			}
		})
	}
}

func TestHeader(t *testing.T) {
	for _, s := range []string{"", "ts_ms,src", schema + ",src"} {
		if _, err := New(strings.NewReader(s), 0, nil); err == nil {
			t.Fatalf("accepted header %q", s)
		}
	}
	h := strings.Split(schema, ",")
	v := strings.Split(good, ",")
	h[0], h[1] = h[1], h[0]
	v[0], v[1] = v[1], v[0]
	r, err := New(strings.NewReader(strings.Join(h, ",")+"\r\n"+strings.Join(v, ",")), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	e, err := r.Next(context.Background())
	if err != nil || e.TsMs != 1 {
		t.Fatal(e, err)
	}
}

func TestOrder(t *testing.T) {
	r, err := New(strings.NewReader(schema+"\n"+good+"\n\n"+"0"+good[1:]), 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = r.Next(context.Background()); err != nil {
		t.Fatal(err)
	}
	if _, err = r.Next(context.Background()); err == nil || !strings.Contains(err.Error(), "line 4") {
		t.Fatal(err)
	}
}

func FuzzReader(f *testing.F) {
	for _, s := range []string{good, "", ",", "\"bad\n" + good} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		r, err := New(strings.NewReader(schema+"\n"+s), 0, nil)
		if err != nil {
			t.Fatal(err)
		}
		for {
			_, err = r.Next(context.Background())
			if err != nil {
				break
			}
		}
		if r.Valid+r.Invalid > int64(strings.Count(s, "\n")+1) {
			t.Fatal("reader failed to advance")
		}
	})
}
