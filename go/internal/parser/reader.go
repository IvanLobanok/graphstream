// Package parser streams one canonical CSV record per physical line.
package parser

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"errors"
	"fmt"
	"io"
	"net/netip"
	"strconv"
	"strings"
	"time"

	"github.com/IvanLobanok/graphstream/internal/event"
)

const schema = "ts_ms,src,dst,sport,dport,proto,duration_us,fwd_pkts,bwd_pkts,fwd_bytes,bwd_bytes,syn_flag,rst_flag,ack_flag,failed,label_bin,attack_type,day"

type Reader struct {
	day            string
	source         *bufio.Reader
	raw            bytes.Reader
	csv            *csv.Reader
	index          [18]int
	width          int
	line           int
	last           int64
	Valid, Invalid int64
	Hosts, Attacks event.Names
	logf           func(string, ...any)
	logLimit       int
}

func New(source io.Reader, logLimit int, logf func(string, ...any)) (*Reader, error) {
	if logLimit < 0 {
		return nil, errors.New("negative log limit")
	}
	r := &Reader{source: bufio.NewReader(source), logLimit: logLimit, logf: logf, line: 1}
	r.csv = csv.NewReader(&r.raw)
	r.csv.ReuseRecord = true
	header, err := r.read()
	if err != nil {
		return nil, fmt.Errorf("header line 1: %w", err)
	}
	cols := make(map[string]int, len(header))
	for i, col := range header {
		col = strings.TrimSpace(strings.TrimPrefix(col, "\uFEFF"))
		if _, ok := cols[col]; ok {
			return nil, fmt.Errorf("header line 1: duplicate column %q", col)
		}
		cols[col] = i
	}
	for i, key := range strings.Split(schema, ",") {
		pos, ok := cols[key]
		if !ok {
			return nil, fmt.Errorf("header line 1: missing column %q", key)
		}
		r.index[i] = pos
	}
	r.width = len(header)
	return r, nil
}

// read isolates malformed quotes to one physical line. Canonical string fields
// contain no embedded newlines. A blank line is a rejected record, not EOF.
func (r *Reader) read() ([]string, error) {
	line, err := r.source.ReadSlice('\n')
	if errors.Is(err, bufio.ErrBufferFull) {
		prefix := bytes.Clone(line)
		tail, readErr := r.source.ReadBytes('\n')
		line = append(prefix, tail...)
		err = readErr
	}
	if err != nil && (!errors.Is(err, io.EOF) || len(line) == 0) {
		return nil, err
	}
	if len(bytes.TrimSpace(line)) == 0 {
		return nil, nil
	}
	r.raw.Reset(line)
	return r.csv.Read()
}

func (r *Reader) Line() int { return r.line }

func (r *Reader) Next(ctx context.Context) (event.Event, error) {
	for {
		if err := ctx.Err(); err != nil {
			return event.Event{}, err
		}
		r.line++
		record, err := r.read()
		if err != nil {
			var syntax *csv.ParseError
			if !errors.As(err, &syntax) {
				return event.Event{}, err
			}
		}
		var e event.Event
		if err == nil {
			e, err = r.decode(record)
		}
		if err != nil {
			r.Invalid++
			if r.Invalid <= int64(r.logLimit) && r.logf != nil {
				r.logf("line %d: %v", r.line, err)
			}
			continue
		}
		if r.Valid > 0 && e.TsMs < r.last {
			return event.Event{}, fmt.Errorf("line %d: timestamp %d precedes %d", r.line, e.TsMs, r.last)
		}
		r.Valid++
		r.last = e.TsMs
		return e, nil
	}
}

func (r *Reader) decode(record []string) (event.Event, error) {
	var e event.Event
	if len(record) != r.width {
		return e, fmt.Errorf("expected %d fields, got %d", r.width, len(record))
	}
	get := func(i int) string { return record[r.index[i]] }
	ts, err := strconv.ParseInt(get(0), 10, 64)
	if err != nil {
		return e, fmt.Errorf("ts_ms: %w", err)
	}
	for _, idx := range [...]int{1, 2} {
		if _, err := netip.ParseAddr(get(idx)); err != nil {
			return e, fmt.Errorf("host address: %w", err)
		}
	}
	// Widths match the canonical port, protocol, counter and binary fields.
	var nums [13]uint64
	for j, bits := range [...]int{16, 16, 8, 64, 64, 64, 64, 64, 64, 64, 64, 1, 1} {
		n, err := strconv.ParseUint(get(j+3), 10, bits)
		if err != nil {
			return e, fmt.Errorf("%s: %w", strings.Split(schema, ",")[j+3], err)
		}
		nums[j] = n
	}
	if get(16) == "" {
		return e, errors.New("empty attack_type")
	}
	if r.day == "" || get(17) != r.day {
		if _, err := time.Parse(time.DateOnly, get(17)); err != nil {
			return e, fmt.Errorf("day: %w", err)
		}
		r.day = strings.Clone(get(17))
	}
	e.Flow = event.Flow{TsMs: ts, Src: r.Hosts.Intern(get(1)), Dst: r.Hosts.Intern(get(2)),
		Sport: uint16(nums[0]), Dport: uint16(nums[1]), Proto: uint8(nums[2]), DurationUs: nums[3],
		FwdPkts: nums[4], BwdPkts: nums[5], FwdBytes: nums[6], BwdBytes: nums[7], SynFlag: nums[8],
		RstFlag: nums[9], AckFlag: nums[10], Failed: nums[11] == 1}
	e.Label = uint8(nums[12])
	e.AttackType = r.Attacks.Intern(get(16))
	e.Day = r.day
	return e, nil
}
