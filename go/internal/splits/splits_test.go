package splits

import (
	"os"
	"path/filepath"
	"testing"
)

func TestManifest(t *testing.T) {
	p := filepath.Join(t.TempDir(), "m")
	for _, test := range []struct {
		body string
		ok   bool
	}{
		{`{"mode":"within_day_chrono","blocks":[{"start_ms":0,"end_ms":4,"split":"train"}]}`, true},
		{`{"mode":"bad"}`, false}, {`{"mode":"by_day","blocks":[{"start_ms":3,"end_ms":2}]}`, false},
	} {
		if err := os.WriteFile(p, []byte(test.body), 0600); err != nil {
			t.Fatal(err)
		}
		m, err := Load(p)
		if (err == nil) != test.ok {
			t.Fatal(err)
		}
		if test.ok && (m.Assign(0, 4) != "train" || m.Assign(2, 5) != "gap") {
			t.Fatal(m)
		}
	}
	m := Manifest{Mode: "random_diagnostic"}
	counts := map[string]int{}
	for i := int64(0); i < 100; i++ {
		counts[m.Assign(i, i+1)]++
	}
	if len(counts) != 3 {
		t.Fatal(counts)
	}
}
