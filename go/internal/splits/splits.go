// Package splits assigns complete half-open windows to protocol blocks.
package splits

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"os"
)

type Block struct {
	Start int64  `json:"start_ms"`
	End   int64  `json:"end_ms"`
	Split string `json:"split"`
}
type Manifest struct {
	Mode   string
	Seed   int
	T0     int64
	Blocks []Block
}

func Load(path string) (Manifest, error) {
	var m Manifest
	raw, err := os.ReadFile(path)
	if err != nil {
		return m, err
	}
	if err = json.Unmarshal(raw, &m); err != nil {
		return m, err
	}
	if m.Mode != "by_day" && m.Mode != "within_day_chrono" && m.Mode != "random_diagnostic" {
		return m, fmt.Errorf("unknown manifest mode %q", m.Mode)
	}
	for i, b := range m.Blocks {
		if b.End <= b.Start || (i > 0 && b.Start < m.Blocks[i-1].End) || (b.Split != "train" && b.Split != "val" && b.Split != "test") {
			return m, fmt.Errorf("invalid split block %d", i)
		}
	}
	return m, nil
}
func (m Manifest) Assign(a, b int64) string {
	if m.Mode == "random_diagnostic" {
		hash := sha256.Sum256([]byte(fmt.Sprintf("%d:%d", m.Seed, a)))
		n := binary.BigEndian.Uint64(hash[:8]) % 100
		if n < 60 {
			return "train"
		}
		if n < 80 {
			return "val"
		}
		return "test"
	}
	for _, block := range m.Blocks {
		if block.Start <= a && b <= block.End {
			return block.Split
		}
	}
	return "gap"
}
