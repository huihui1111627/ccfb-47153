package sim

// Scheduler is the uplink queuing discipline.
type Scheduler interface {
	Mode() SchedulerMode
	enqueue(e *Engine, p *Packet, now Time)
	pull(now Time) *Packet
	// pendingBytes returns raw queued bytes (for UI and admission checks).
	pendingBytes() int
	pendingPkts() int
	reset(e *Engine)
}

// ---------------------------------------------------------------- FIFO ----

type fifoScheduler struct {
	q *fifoQueue
}

func newFIFOScheduler(capBytes int) *fifoScheduler {
	return &fifoScheduler{q: newFIFOQueue(capBytes, 20000)}
}

func (s *fifoScheduler) Mode() SchedulerMode { return ModeFIFO }

func (s *fifoScheduler) enqueue(e *Engine, p *Packet, now Time) {
	p.EnqTime = now
	if !s.q.push(p) {
		s.q.drops++
		e.onSchedulerDrop(p, now, false)
		Recycle(p)
		return
	}
	e.upLink.tryPull(now)
}

func (s *fifoScheduler) pull(now Time) *Packet { return s.q.pop() }
func (s *fifoScheduler) pendingBytes() int     { return s.q.bytes }
func (s *fifoScheduler) pendingPkts() int      { return s.q.pkts }
func (s *fifoScheduler) reset(e *Engine) {
	s.q.reset()
}

// ---------------------------------------------------------------- SMART ----

type smartScheduler struct {
	eng *Engine

	// flow table: slot -> flowID+1 (0 = empty). When the table is full, flows
	// share one overflow slot served round-robin; every flow in the bucket
	// gets the same quantum, so cross-flow unfairness stays bounded.
	slots     []int32
	overflow  []int32 // flow IDs sharing the overflow slot
	ovDeficit int
	ovCur     int
	ovActive  bool

	// DRR active lists: band 0 = sparse/priority, band 1 = regular.
	// The overflow slot is represented by the special index len(slots).
	active0  []int32
	active1  []int32
	inList   []bool // indexed by slot, length len(slots)+1
	cur0     int
	cur1     int
	quantum  int

	// CoDel state (applied to the aggregate dequeue stream)
	firstAbove Time
	dropNext   Time
	count      int64
	dropCount  int64
	markCount  int64
	dropping   bool

	// ACK filtering savings (uplink)
	ackFiltered     int64
	ackFilteredWire int64

	// flow-table pressure stats
	overflowFlows   int64 // distinct flows currently in overflow bucket
	maxOverflow     int64
}

const overflowSlot = -2 // marker stored on Flow.slot

func newSmartScheduler(e *Engine) *smartScheduler {
	n := e.Cfg.FlowTableSize
	return &smartScheduler{
		eng:       e,
		slots:     make([]int32, n),
		inList:    make([]bool, n+1),
		quantum:   1514,
	}
}

func (s *smartScheduler) Mode() SchedulerMode { return ModeSmart }

// hashFlow maps a flow id to a flow-table slot.
func (s *smartScheduler) hashFlow(id int32) int {
	h := uint32(id) * 2654435761
	return int(h>>16) % len(s.slots)
}

// assignSlot gives a flow its accounting slot. When no free slot exists the
// flow joins the bounded overflow bucket.
func (s *smartScheduler) assignSlot(f *Flow) {
	if f.slot != -1 {
		return
	}
	n := len(s.slots)
	start := s.hashFlow(f.ID)
	for i := 0; i < n; i++ {
		idx := (start + i) % n
		if s.slots[idx] == 0 {
			s.slots[idx] = f.ID + 1
			f.slot = idx
			return
		}
	}
	f.slot = overflowSlot
	s.overflow = append(s.overflow, f.ID)
	s.overflowFlows = int64(len(s.overflow))
	if s.overflowFlows > s.maxOverflow {
		s.maxOverflow = s.overflowFlows
	}
}

func (s *smartScheduler) pendingBytes() int {
	total := 0
	for _, f := range s.eng.flows {
		if f != nil && f.Alive {
			total += f.qBytes
		}
	}
	return total
}

func (s *smartScheduler) pendingPkts() int {
	total := 0
	for _, f := range s.eng.flows {
		if f != nil && f.Alive {
			total += f.qPkts
		}
	}
	return total
}

// activate/deactivate are retained as no-op hooks: list membership is rebuilt
// deterministically by resyncLists on every pull, which avoids the duplicate
// and stale-entry hazards of incremental list edits.
func (s *smartScheduler) activate(f *Flow) {}

func (s *smartScheduler) deactivate(slot int, band int) {}

// flowAt resolves a DRR list slot to a flow. The overflow pseudo-slot is
// served round-robin inside drrPull, so here it returns nil.
func (s *smartScheduler) flowAt(slot int) *Flow {
	if slot == len(s.slots) {
		return nil
	}
	return s.eng.flow(s.slots[slot] - 1)
}

func (s *smartScheduler) reset(e *Engine) {
	for _, f := range e.flows {
		if f == nil {
			continue
		}
		for f.qHead != nil {
			p := f.qPop()
			Recycle(p)
		}
		f.deficit = 0
		f.slot = -1
	}
	for i := range s.slots {
		s.slots[i] = 0
	}
	for i := range s.inList {
		s.inList[i] = false
	}
	s.overflow = nil
	s.active0 = nil
	s.active1 = nil
	s.cur0, s.cur1 = 0, 0
	s.ovCur, s.ovDeficit, s.ovActive = 0, 0, false
	s.firstAbove = 0
}
