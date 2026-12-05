// Package pipeline dispatches event roles to bounded shard queues and synchronizes window closure.
package pipeline

import (
	"context"
	"fmt"
	hdr "github.com/HdrHistogram/hdrhistogram-go"
	"github.com/IvanLobanok/graphstream/internal/event"
	"github.com/IvanLobanok/graphstream/internal/parser"
	"github.com/IvanLobanok/graphstream/internal/replayer"
	"github.com/IvanLobanok/graphstream/internal/window"
	"golang.org/x/sync/errgroup"
	"syscall"
	"time"
)

type Config struct {
	Measure    bool   `yaml:"measure"`
	Input      string `yaml:"input"`
	Manifest   string `yaml:"manifest"`
	Out        string `yaml:"out"`
	Window     int64  `yaml:"window_ms"`
	Step       int64  `yaml:"step_ms"`
	Detector   string `yaml:"detector"`
	Online     bool   `yaml:"online_update"`
	Shards     int    `yaml:"shards"`
	Queue      int    `yaml:"queue"`
	Policy     string `yaml:"policy"`
	Nodes      int    `yaml:"max_nodes"`
	Neighbours int    `yaml:"max_neighbours"`
	Idle       int64  `yaml:"idle_ms"`
	Seed       int64  `yaml:"seed"`
	Export     bool   `yaml:"export_features"`
	Mode       string `yaml:"mode"`
	Speed      int    `yaml:"speed"`
	Every      int    `yaml:"keep_every"`
	Mask       int    `yaml:"feature_count"`
}

func Defaults() Config {
	return Config{Window: 60000, Step: 30000, Detector: "stat", Shards: 1, Queue: 512, Policy: "block", Seed: 17, Mode: "fast", Speed: 1, Every: 1, Mask: 9}
}
func (c Config) Validate() error {
	if c.Step <= 0 || c.Window < c.Step || c.Window%c.Step != 0 || c.Window/c.Step > 10000 || c.Shards < 1 || c.Shards > 256 || c.Queue < 2 || c.Queue > 1000000 || c.Every < 1 || c.Mask < 1 || c.Mask > 9 || c.Nodes < 0 || (c.Nodes > 0 && c.Nodes < c.Shards) || c.Neighbours < 0 || c.Idle < 0 || (c.Policy != "block" && c.Policy != "drop") {
		return fmt.Errorf("invalid pipeline configuration: %+v", c)
	}
	return (replayer.Config{Mode: c.Mode, Speed: c.Speed}).Validate()
}

type Stats struct {
	Measurement                                          *Measurement `json:",omitempty"`
	Read, Kept, Dropped, HostsEvicted, NeighboursEvicted int64
	MaxQueue                                             int
	ElapsedS, EventsPerS                                 float64
}
type msg struct {
	e                          event.Event
	outgoing, both, tick, emit bool
	stamp                      time.Time
}
type reply struct {
	rows         []window.Row
	hosts, edges int64
}
type Sink func(id, start int64, rows []window.Row) error

func Stream(ctx context.Context, r *parser.Reader, c Config, t0 int64, sink Sink) (Stats, error) {
	var stats Stats
	if err := c.Validate(); err != nil {
		return stats, err
	}
	startClock := time.Now()
	queues := make([]chan msg, c.Shards)
	replies := make(chan reply, c.Shards)
	var workers errgroup.Group
	latency := make([]*hdr.Histogram, c.Shards)
	var closeLatency *hdr.Histogram
	var initial syscall.Rusage
	if c.Measure {
		stats.Measurement = &Measurement{}
		closeLatency = histogram()
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &initial)
	}
	for i := range queues {
		q := make(chan msg, c.Queue)
		queues[i] = q
		s := window.New(int(c.Window / c.Step))
		limit := c.Nodes / c.Shards
		if i < c.Nodes%c.Shards {
			limit++
		}
		s.SetLimits(window.Limits{Hosts: limit, Neighbours: c.Neighbours, IdleMs: c.Idle})
		if c.Measure {
			latency[i] = histogram()
		}
		workers.Go(func() error {
			for m := range q {
				if m.tick {
					var rows []window.Row
					if m.emit {
						rows = s.Rows()
					}
					s.Advance()
					h, e := s.Evictions()
					replies <- reply{rows, h, e}
					continue
				}
				s.Add(m.e, m.outgoing)
				if m.both {
					s.Add(m.e, false)
				}
				if c.Measure && m.outgoing {
					record(latency[i], m.stamp)
				}
			}
			return nil
		})
	}
	defer func() {
		for _, q := range queues {
			close(q)
		}
		_ = workers.Wait()
	}()
	if c.Measure {
		stats.Measurement.InitSeconds = time.Since(startClock).Seconds()
	}
	step := int64(0)
	count := c.Window / c.Step
	tick := func() error {
		var began time.Time
		if c.Measure {
			began = time.Now()
		}
		id := step - count + 1
		for _, q := range queues {
			q <- msg{tick: true, emit: id >= 0}
		}
		var rows []window.Row
		stats.HostsEvicted = 0
		stats.NeighboursEvicted = 0
		for range queues {
			p := <-replies
			rows = append(rows, p.rows...)
			stats.HostsEvicted += p.hosts
			stats.NeighboursEvicted += p.edges
		}
		step++
		if id >= 0 && len(rows) > 0 {
			err := sink(id, t0+id*c.Step, rows)
			if c.Measure {
				record(closeLatency, began)
			}
			return err
		}
		return nil
	}
	last := int64(-1)
	err := replayer.Run(ctx, r, replayer.Config{Mode: c.Mode, Speed: c.Speed}, func(e event.Event) error {
		stats.Read++
		if e.TsMs < t0 {
			return fmt.Errorf("event before manifest origin")
		}
		target := (e.TsMs - t0) / c.Step
		for step < target {
			if err := tick(); err != nil {
				return err
			}
			if step > last+count && step < target {
				step = target
			}
		}
		last = target
		if (stats.Read-1)%int64(c.Every) != 0 {
			return nil
		}
		a, b := int(e.Src)%c.Shards, int(e.Dst)%c.Shards
		if c.Policy == "drop" && (len(queues[a]) == cap(queues[a]) || len(queues[b]) == cap(queues[b])) {
			stats.Dropped++
			return nil
		}
		var stamp time.Time
		if c.Measure {
			stamp = time.Now()
			if stats.Read%8192 == 0 {
				sampleHeap(stats.Measurement)
			}
		}
		queues[a] <- msg{e: e, outgoing: true, both: a == b, stamp: stamp}
		if a != b {
			queues[b] <- msg{e: e}
		}
		stats.MaxQueue = max(stats.MaxQueue, len(queues[a]), len(queues[b]))
		stats.Kept++
		return nil
	})
	if err == nil && last >= 0 {
		for step < last+count {
			if err = tick(); err != nil {
				break
			}
		}
	}
	if c.Measure && err == nil {
		merged := histogram()
		for _, h := range latency {
			merged.Merge(h)
		}
		m := stats.Measurement
		m.P95Us = merged.ValueAtQuantile(95)
		m.P99Us = merged.ValueAtQuantile(99)
		m.CloseP95Us = closeLatency.ValueAtQuantile(95)
		m.CloseP99Us = closeLatency.ValueAtQuantile(99)
		m.LatencyCDF = make(map[int]int64)
		for k := 1; k <= 100; k++ {
			m.LatencyCDF[k] = merged.ValueAtQuantile(float64(k))
		}
		sampleHeap(m)
		var usage syscall.Rusage
		_ = syscall.Getrusage(syscall.RUSAGE_SELF, &usage)
		m.PeakRSSKiB = usage.Maxrss
		m.CPUSeconds = cpuTime(usage) - cpuTime(initial)
	}
	stats.ElapsedS = time.Since(startClock).Seconds()
	stats.EventsPerS = float64(stats.Read) / stats.ElapsedS
	return stats, err
}
