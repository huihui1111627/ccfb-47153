package sim

// Stats holds global and interval counters for one run.
type Stats struct {
	Houses int

	// cumulative
	UpWireTime   Time // line time estimated from cell-rounded lengths
	UpNaiveTime  Time // line time estimated from raw lengths
	DownWireTime Time
	DownNaive    Time
	UpWireBytes  int64
	UpNaiveBytes int64
	DnWireBytes  int64
	DnNaiveBytes int64

	Drops        int64
	Marks        int64
	EnqDrops     int64 // tail / per-flow-cap drops at enqueue
	CodelDrops   int64 // drops triggered by persistent sojourn
	OperatorDrops int64

	AckFiltered     int64
	AckFilteredWire int64 // uplink bytes saved

	// downlink local control
	DLCutEvents   int64
	DLCostBytes   int64 // capacity bytes not used while control was active
	DLCostWindow  Time
	DLLastQDelay  Time
	DLBaseRTT     Time

	// flow-table pressure
	OverflowNow   int64
	OverflowMax   int64
	OverflowBytes int64

	// rate changes
	RateEvents  int
	MaxQAfterCut Time // worst uplink sojourn seen within 2s of a rate cut
	lastCut      Time

	// per-household cumulative delivered bytes (both directions)
	HouseBytes []int64
	HouseUp    []int64
	HouseDown  []int64

	// interval (between ticks) bookkeeping
	tickStart      Time
	intervalUp     int64
	intervalDown   int64
	intervalHouse  []int64
	intervalHouseUp   []int64
	intervalHouseDown []int64
	intervalDrops  int64
	intervalMarks  int64
	intervalSojourn *Histogram

	snaps     []*Snapshot
	snapHead  int
	snapCount int
}

const snapshotRing = 600

func (s *Stats) pushSnapshot(snap *Snapshot) {
	if len(s.snaps) < snapshotRing {
		s.snaps = append(s.snaps, snap)
		s.snapCount = len(s.snaps)
		return
	}
	s.snaps[s.snapHead] = snap
	s.snapHead = (s.snapHead + 1) % snapshotRing
	s.snapCount = snapshotRing
}

// Snapshots returns the most recent n snapshots in chronological order.
func (s *Stats) Snapshots(n int) []*Snapshot {
	if n > s.snapCount {
		n = s.snapCount
	}
	out := make([]*Snapshot, 0, n)
	start := (s.snapHead - n + snapshotRing) % snapshotRing
	if s.snapCount < snapshotRing {
		start = s.snapCount - n
	}
	for i := 0; i < n; i++ {
		out = append(out, s.snaps[(start+i)%snapshotRing])
	}
	return out
}

// LatestSnapshot returns the newest snapshot or nil.
func (s *Stats) LatestSnapshot() *Snapshot {
	if s.snapCount == 0 {
		return nil
	}
	idx := (s.snapHead - 1 + snapshotRing) % snapshotRing
	if s.snapCount < snapshotRing {
		idx = s.snapCount - 1
	}
	return s.snaps[idx]
}

func NewStats(houses int) *Stats {
	return &Stats{
		Houses:           houses,
		HouseBytes:       make([]int64, houses),
		HouseUp:          make([]int64, houses),
		HouseDown:        make([]int64, houses),
		intervalHouse:    make([]int64, houses),
		intervalHouseUp:  make([]int64, houses),
		intervalHouseDown: make([]int64, houses),
		intervalSojourn:  NewHistogram(),
	}
}

func (s *Stats) recordSojourn(d Time) {
	s.intervalSojourn.Add(d)
	if s.lastCut > 0 && d > s.MaxQAfterCut {
		s.MaxQAfterCut = d
	}
}

func (s *Stats) recordMark(p *Packet, now Time) {
	s.Marks++
	s.intervalMarks++
}

func (s *Stats) recordDrop(atEnqueue bool) {
	s.Drops++
	s.intervalDrops++
	if atEnqueue {
		s.EnqDrops++
	} else {
		s.CodelDrops++
	}
}

func (s *Stats) recordRateChange(now Time, up, down int64) {
	s.RateEvents++
	s.lastCut = now
}

// houseDelivery credits delivered data to a household.
func (s *Stats) houseDelivery(house int32, dir Direction, bytes int64) {
	if int(house) >= s.Houses {
		return
	}
	s.HouseBytes[house] += bytes
	s.intervalHouse[house] += bytes
	if dir == Up {
		s.HouseUp[house] += bytes
		s.intervalUp += bytes
		s.intervalHouseUp[house] += bytes
	} else {
		s.HouseDown[house] += bytes
		s.intervalDown += bytes
		s.intervalHouseDown[house] += bytes
	}
}
