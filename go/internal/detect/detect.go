// Package detect scores numerical features without access to labels or identifiers.
package detect

import (
	"fmt"
	"github.com/IvanLobanok/graphstream/internal/window"
	"math"
	"math/rand"
)

type F = window.Features
type Detector interface {
	Name() string
	Score(F) float64
	Learn(F)
	Update(F)
}

func Transform(f F) F {
	for i, x := range f {
		if i != 6 {
			f[i] = math.Log1p(x)
		}
	}
	return f
}

type Stat struct {
	n        int
	mean, m2 F
}

func (*Stat) Name() string { return "stat" }
func (s *Stat) Learn(f F) {
	s.n++
	for i, x := range f {
		d := x - s.mean[i]
		s.mean[i] += d / float64(s.n)
		s.m2[i] += d * (x - s.mean[i])
	}
}
func (s *Stat) Update(f F) { s.Learn(f) }
func (s *Stat) Score(f F) float64 {
	if s.n < 2 {
		return 0
	}
	var score float64
	for i, x := range f {
		scale := math.Sqrt(s.m2[i] / float64(s.n-1))
		score = math.Max(score, (x-s.mean[i])/math.Max(scale, 0.1))
	}
	return score
}

type Rules struct{}

func (Rules) Name() string      { return "rules" }
func (Rules) Score(f F) float64 { return f[6] * (1 - math.Exp(-f[4])) }
func (Rules) Learn(F)           {}
func (Rules) Update(F)          {}

type node struct {
	dim      int
	mid      float64
	ref, cur int
}
type HST struct {
	trees [][]node
	warm  []F
	rng   *rand.Rand
	count int
}

const profile = 250
const depth = 8

func NewHST(seed int64) *HST { return &HST{rng: rand.New(rand.NewSource(seed))} }
func (*HST) Name() string    { return "hst" }
func (h *HST) split(t []node, i int, lo, hi F) {
	if 2*i+1 >= len(t) {
		return
	}
	q := h.rng.Intn(len(lo))
	p := (lo[q] + hi[q]) / 2
	t[i].dim = q
	t[i].mid = p
	left := hi
	left[q] = p
	right := lo
	right[q] = p
	h.split(t, 2*i+1, lo, left)
	h.split(t, 2*i+2, right, hi)
}
func (h *HST) build() {
	lo, hi := h.warm[0], h.warm[0]
	for _, f := range h.warm {
		for j, x := range f {
			lo[j] = math.Min(lo[j], x)
			hi[j] = math.Max(hi[j], x)
		}
	}
	for k := 0; k < 25; k++ {
		var a, b F
		for j := range a {
			u := h.rng.Float64()
			radius := 2 * math.Max(u, 1-u)
			width := math.Max(hi[j]-lo[j], 0.1)
			a[j] = lo[j] + (u-radius)*width
			b[j] = lo[j] + (u+radius)*width
		}
		t := make([]node, (1<<(depth+1))-1)
		h.split(t, 0, a, b)
		h.trees = append(h.trees, t)
	}
	for _, f := range h.warm {
		h.record(f)
	}
	h.warm = nil
}
func next(i int, n node, f F) int {
	if f[n.dim] < n.mid {
		return 2*i + 1
	}
	return 2*i + 2
}
func (h *HST) record(f F) {
	for _, t := range h.trees {
		for i := 0; i < len(t); i = next(i, t[i], f) {
			t[i].cur++
		}
	}
	h.count++
	if h.count == profile {
		for _, t := range h.trees {
			for j := range t {
				t[j].ref = t[j].cur
				t[j].cur = 0
			}
		}
		h.count = 0
	}
}
func (h *HST) Learn(f F) {
	if len(h.trees) == 0 {
		h.warm = append(h.warm, f)
		if len(h.warm) == profile {
			h.build()
		}
		return
	}
	h.record(f)
}
func (h *HST) Update(f F) {
	if len(h.trees) > 0 {
		h.record(f)
	}
}
func (h *HST) Score(f F) float64 {
	var total int
	for _, t := range h.trees {
		for i, l := 0, 0; ; l++ {
			n := t[i]
			if l == depth || n.ref <= profile/10 {
				total += n.ref << l
				break
			}
			i = next(i, n, f)
		}
	}
	return -float64(total)
}
func New(name string, seed int64) (Detector, error) {
	switch name {
	case "stat":
		return &Stat{}, nil
	case "rules":
		return Rules{}, nil
	case "hst":
		return NewHST(seed), nil
	}
	return nil, fmt.Errorf("unknown detector %q", name)
}
