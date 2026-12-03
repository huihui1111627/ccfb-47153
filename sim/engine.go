package sim

import (
	"container/heap"
	"sync"
)

// RateStep changes the provisioned line bandwidth at time At.
type RateStep struct {
	At      Time
	UpBPS   int64
	DownBPS int64
}

// Config configures one simulation run.
type Config struct {
	Seed          int64
	Duration      Time
	Households    int
	FlowTableSize int // max number of per-flow accounting entries (smart mode)
	UpBPS         int64
	DownBPS       int64
	Rates         []RateStep
	PropDelay     Time // one-way propagation beyond the managed queues
	Mode          SchedulerMode
	// Tunables (0 -> defaults)
	TargetQDelay Time
	CoDelInterval Time
	SparseBPS    int64
	PerFlowCap   int
	FIFOCapBytes int
	WebControl   bool // local downlink control enabled (smart only by default)
	EnableACKFilter bool
}

func (c *Config) defaults() {
	if c.TargetQDelay == 0 {
		c.TargetQDelay = 5 * MS
	}
	if c.CoDelInterval == 0 {
		c.CoDelInterval = 50 * MS
	}
	if c.SparseBPS == 0 {
		c.SparseBPS = 256 * 1024 / 8 // 256 kbit/s
	}
	if c.PerFlowCap == 0 {
		c.PerFlowCap = 64 * 1024
	}
	if c.FIFOCapBytes == 0 {
		c.FIFOCapBytes = 4 * 1024 * 1024
	}
	if c.PropDelay == 0 {
		c.PropDelay = 2 * MS
	}
	if c.FlowTableSize == 0 {
		c.FlowTableSize = 256
	}
	c.WebControl = c.Mode == ModeSmart
	c.EnableACKFilter = c.Mode == ModeSmart
}

// Engine is one discrete-event simulation.
type Engine struct {
	// Mu serializes virtual-time advancement against external control actions
	// (mode switch, on-demand snapshots) when the engine is driven from a
	// separate goroutine, such as the web dashboard.
	Mu     sync.Mutex
	Cfg    Config
	rng    *PCG32
	now    Time
	heap   eventHeap
	evSeq  int64

	flows  []*Flow
	byID   map[int32]*Flow
	house  int

	upLink   *Link
	downLink *Link
	sched    Scheduler
	opQ      *fifoQueue // operator-side downlink FIFO (outside local control)

	// stats
	stats    *Stats
	histQ    *Histogram // uplink smart/FIFO aggregate sojourn
	histDL   *Histogram // downlink sojourn at operator FIFO
	dlCtrl   *downController

	stopAt   Time
	running  bool
}

// NewEngine builds an engine and the configured scenario.
func NewEngine(cfg Config) (*Engine, error) {
	cfg.defaults()
	e := &Engine{
		Cfg:    cfg,
		rng:    NewPCG32(uint64(cfg.Seed)*2862933555777941757 + 3037000493),
		byID:   make(map[int32]*Flow),
		house:  cfg.Households,
		histQ:  NewHistogram(),
		histDL: NewHistogram(),
		stats:  NewStats(cfg.Households),
	}
	e.upLink = NewLink(Up, cfg.UpBPS, cfg.PropDelay)
	e.downLink = NewLink(Down, cfg.DownBPS, cfg.PropDelay)
	e.upLink.eng = e
	e.downLink.eng = e
	e.opQ = newFIFOQueue(8*1024*1024, 20000)
	if cfg.Mode == ModeSmart {
		e.sched = newSmartScheduler(e)
	} else {
		e.sched = newFIFOScheduler(cfg.FIFOCapBytes)
	}
	if cfg.WebControl {
		e.dlCtrl = newDownController(e)
	}
	buildScenario(e)
	return e, nil
}

// Now returns the current virtual time.
func (e *Engine) Now() Time { return e.now }

// Stats returns the live stats collector.
func (e *Engine) Stats() *Stats { return e.stats }

// Scheduler returns the active scheduler (for mode switches and UI).
func (e *Engine) Scheduler() Scheduler { return e.sched }

// ExportFlows exposes flows for diagnostics/reporting.
func (e *Engine) ExportFlows() []*Flow { return e.flows }

// HistQ returns the aggregate uplink sojourn histogram.
func (e *Engine) HistQ() *Histogram { return e.histQ }

// HistDL returns the downlink operator-queue sojourn histogram.
func (e *Engine) HistDL() *Histogram { return e.histDL }

// ForceSnapshot builds a snapshot for the current state on demand (used by the
// dashboard after a control action, between regular stats ticks).
func (e *Engine) ForceSnapshot() *Snapshot {
	return e.buildSnapshot(e.now)
}

func (e *Engine) schedule(when Time, typ uint8, flowID int32, dir Direction, ver int64) {
	e.evSeq++
	ev := newEvent(when, typ, flowID, dir, ver)
	ev.seq = e.evSeq
	heap.Push(&e.heap, ev)
}

func (e *Engine) scheduleApp(f *Flow, at Time) {
	// de-duplicate: never schedule an app wake at or before one already armed,
	// otherwise self-scheduling senders accumulate unbounded same-time events.
	if f.NextAppTx != 0 && at <= f.NextAppTx {
		return
	}
	f.NextAppTx = at
	e.schedule(at, EvAppWake, f.ID, f.Dir, 0)
}

// RunUntil advances virtual time up to t, firing events. Returns false when the
// event queue is exhausted before t.
func (e *Engine) RunUntil(t Time) bool {
	e.running = true
	e.stopAt = t
	for e.heap.Len() > 0 {
		ev := e.heap.items[0]
		if ev.when > t {
			break
		}
		heap.Pop(&e.heap)
		e.now = ev.when
		e.dispatch(ev)
		eventFree = append(eventFree, ev)
	}
	e.running = false
	if e.heap.Len() == 0 {
		return false
	}
	return true
}

// RunToEnd runs until the configured duration.
func (e *Engine) RunToEnd() {
	e.RunUntil(e.Cfg.Duration)
}

// NextEventTime reports the time of the next pending event or Duration.
func (e *Engine) NextEventTime() Time {
	if e.heap.Len() == 0 {
		return e.Cfg.Duration
	}
	return e.heap.items[0].when
}

// HeapLen reports pending event count (diagnostics).
func (e *Engine) HeapLen() int { return e.heap.Len() }

// HeapItems exposes pending events for diagnostics.
func (e *Engine) HeapItems() []*Event { return e.heap.items }

func (e *Engine) dispatch(ev *Event) {
	switch ev.typ {
	case EvAppWake:
		if f := e.flow(ev.flowID); f != nil && f.Alive {
			e.appWake(f)
		}
	case EvRTO:
		if f := e.flow(ev.flowID); f != nil && f.Alive && ev.ver == f.rtoVer {
			e.rtoFire(f)
		}
	case EvDelayACK:
		if f := e.flow(ev.flowID); f != nil && f.Alive && ev.ver == f.ackVersion {
			e.sendDelayedACK(f)
		}
	case EvLinkFree:
		e.linkFree(ev.dir)
	case EvRate:
		e.applyRate(ev)
	case EvTick:
		e.onTick(ev)
	case EvFlowEnd:
		if f := e.flow(ev.flowID); f != nil {
			f.Alive = false
		}
	}
}

func (e *Engine) flow(id int32) *Flow {
	if id < 0 || int(id) >= len(e.flows) {
		return nil
	}
	return e.flows[id]
}

func (e *Engine) applyRate(ev *Event) {
	// encoded in ver: step index
	step := e.Cfg.Rates[int(ev.ver)]
	e.upLink.setRate(step.UpBPS, e.now)
	e.downLink.setRate(step.DownBPS, e.now)
	e.stats.recordRateChange(e.now, step.UpBPS, step.DownBPS)
	if e.dlCtrl != nil {
		e.dlCtrl.onRateChange(e.now)
	}
}
