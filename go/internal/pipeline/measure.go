package pipeline

import (
	"runtime"
	"syscall"
	"time"

	hdr "github.com/HdrHistogram/hdrhistogram-go"
)

type Measurement struct {
	P95Us, P99Us, CloseP95Us, CloseP99Us int64
	PeakHeapBytes                        uint64
	PeakRSSKiB                           int64
	CPUSeconds, InitSeconds              float64
	LatencyCDF                           map[int]int64
}

func histogram() *hdr.Histogram { return hdr.New(1, 3600000000, 3) }
func record(h *hdr.Histogram, start time.Time) {
	_ = h.RecordValue(max(1, min(3600000000, time.Since(start).Microseconds())))
}
func cpuTime(u syscall.Rusage) float64 {
	return float64(u.Utime.Sec+u.Stime.Sec) + 1e-6*float64(u.Utime.Usec+u.Stime.Usec)
}
func sampleHeap(m *Measurement) {
	var v runtime.MemStats
	runtime.ReadMemStats(&v)
	m.PeakHeapBytes = max(m.PeakHeapBytes, v.HeapAlloc)
}
