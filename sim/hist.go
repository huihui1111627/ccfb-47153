package sim

// Histogram is a fixed logarithmic-bucket latency histogram (delay in
// nanoseconds). Buckets are shared across all histogram instances so
// percentile values are directly comparable.
type Histogram struct {
	Count int64
	Sum   Time
	Min   Time
	Max   Time
	Buckets []int64 // len == len(histEdges), last bucket is [edge, +inf)
}

// histogram edges in nanoseconds; the last edge starts the overflow bucket.
var histEdges = []Time{
	10 * US, 20 * US, 50 * US,
	100 * US, 200 * US, 500 * US,
	1 * MS, 2 * MS, 5 * MS,
	10 * MS, 20 * MS, 50 * MS,
	100 * MS, 200 * MS, 500 * MS,
	1 * SEC, 2 * SEC, 5 * SEC,
}

func NewHistogram() *Histogram {
	return &Histogram{Min: 1<<63 - 1, Buckets: make([]int64, len(histEdges))}
}

func (h *Histogram) Add(d Time) {
	if d < 0 {
		d = 0
	}
	h.Count++
	h.Sum += d
	if d < h.Min {
		h.Min = d
	}
	if d > h.Max {
		h.Max = d
	}
	idx := 0
	for idx < len(histEdges) && d >= histEdges[idx] {
		idx++
	}
	if idx >= len(h.Buckets) {
		idx = len(h.Buckets) - 1 // overflow bucket
	}
	h.Buckets[idx]++
}

func (h *Histogram) AddAll(o *Histogram) {
	if o == nil || o.Count == 0 {
		return
	}
	h.Count += o.Count
	h.Sum += o.Sum
	if o.Min < h.Min {
		h.Min = o.Min
	}
	if o.Max > h.Max {
		h.Max = o.Max
	}
	for i, c := range o.Buckets {
		h.Buckets[i] += c
	}
}

func (h *Histogram) Reset() {
	h.Count = 0
	h.Sum = 0
	h.Min = 1<<63 - 1
	h.Max = 0
	for i := range h.Buckets {
		h.Buckets[i] = 0
	}
}

// Mean returns the arithmetic mean, 0 when empty.
func (h *Histogram) Mean() Time {
	if h.Count == 0 {
		return 0
	}
	return h.Sum / Time(h.Count)
}

// Percentile returns the p-th percentile (p in [0,1]) using the lower-edge
// convention: smallest edge whose cumulative share reaches p.
func (h *Histogram) Percentile(p float64) Time {
	if h.Count == 0 {
		return 0
	}
	if p <= 0 {
		return h.Min
	}
	target := int64(float64(h.Count)*p + 0.5)
	if target <= 0 {
		target = 1
	}
	var cum int64
	for i, c := range h.Buckets {
		cum += c
		if cum >= target {
			if i == 0 {
				// everything below the first edge
				return histEdges[0] / 2
			}
			if i >= len(histEdges) {
				// overflow bucket: fall back to observed maximum
				return h.Max
			}
			return histEdges[i-1]
		}
	}
	return h.Max
}

// HistSnapshot is the JSON-facing representation.
type HistSnapshot struct {
	EdgesNS []int64 `json:"edges_ns"`
	Counts  []int64 `json:"counts"`
	Count   int64   `json:"count"`
	MeanNS  int64   `json:"mean_ns"`
	P50NS   int64   `json:"p50_ns"`
	P90NS   int64   `json:"p90_ns"`
	P99NS   int64   `json:"p99_ns"`
	MaxNS   int64   `json:"max_ns"`
}

func (h *Histogram) Snapshot() HistSnapshot {
	edges := make([]int64, len(histEdges))
	for i, e := range histEdges {
		edges[i] = int64(e)
	}
	counts := make([]int64, len(h.Buckets))
	copy(counts, h.Buckets)
	return HistSnapshot{
		EdgesNS: edges,
		Counts:  counts,
		Count:   h.Count,
		MeanNS:  int64(h.Mean()),
		P50NS:   int64(h.Percentile(0.50)),
		P90NS:   int64(h.Percentile(0.90)),
		P99NS:   int64(h.Percentile(0.99)),
		MaxNS:   int64(h.Max),
	}
}
