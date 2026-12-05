package detect

import (
	"math"
	"testing"
)

func TestModels(t *testing.T) {
	for _, name := range []string{"stat", "rules", "hst"} {
		d, err := New(name, 17)
		if err != nil || d.Name() != name {
			t.Fatal(name)
		}
		for i := 0; i < 700; i++ {
			f := Transform(F{float64(i % 13), 3, 1, 1, 3, 2, .75, 12, 24})
			a := d.Score(f)
			if a != d.Score(f) || math.IsNaN(a) {
				t.Fatal(a)
			}
			d.Learn(f)
			d.Update(f)
		}
	}
	if _, err := New("x", 0); err == nil {
		t.Fatal("unknown model")
	}
}
func BenchmarkDetector(b *testing.B) {
	h := NewHST(17)
	f := Transform(F{1, 2, 3, 4, 5, 6, .1, 8, 9})
	for i := 0; i < profile; i++ {
		h.Learn(f)
	}
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		h.Score(f)
	}
}
