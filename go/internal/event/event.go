// Package event defines canonical flow records and process-local name tables.
package event

import "strings"

// Flow contains only the fields available to the graph and detectors.
type Flow struct {
	TsMs                                             int64
	Src, Dst                                         uint32
	Sport, Dport                                     uint16
	Proto                                            uint8
	DurationUs, FwdPkts, BwdPkts, FwdBytes, BwdBytes uint64
	SynFlag, RstFlag, AckFlag                        uint64
	Failed                                           bool
}

// Event carries evaluation metadata separately from model inputs.
type Event struct {
	Flow
	Label      uint8
	AttackType uint32
	Day        string
}

// Names maps strings to stable, dense identifiers in first-seen order.
type Names struct {
	ids    map[string]uint32
	values []string
}

func (n *Names) Intern(value string) uint32 {
	if id, ok := n.ids[value]; ok {
		return id
	}
	if n.ids == nil {
		n.ids = make(map[string]uint32)
	}
	if uint64(len(n.values)) > uint64(^uint32(0)) {
		panic("name table exhausted")
	}
	id := uint32(len(n.values))
	value = strings.Clone(value)
	n.values = append(n.values, value)
	n.ids[value] = id
	return id
}

func (n *Names) Name(id uint32) string { return n.values[id] }
func (n *Names) Len() int              { return len(n.values) }
