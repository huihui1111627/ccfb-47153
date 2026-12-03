package sim

// fifoQueue is a simple byte-and-packet-capped FIFO used for:
//   - the uplink FIFO comparison scheduler, and
//   - the operator-side downlink queue that local control tries to keep short.
type fifoQueue struct {
	head, tail *Packet
	bytes      int
	pkts       int
	capBytes   int
	capPkts    int
	drops      int64
	enqTotal   int64
}

func newFIFOQueue(capBytes, capPkts int) *fifoQueue {
	return &fifoQueue{capBytes: capBytes, capPkts: capPkts}
}

func (q *fifoQueue) push(p *Packet) bool {
	if q.bytes+p.Len > q.capBytes || (q.capPkts > 0 && q.pkts >= q.capPkts) {
		return false
	}
	p.Next = nil
	if q.tail != nil {
		q.tail.Next = p
	} else {
		q.head = p
	}
	q.tail = p
	q.bytes += p.Len
	q.pkts++
	q.enqTotal++
	return true
}

func (q *fifoQueue) pop() *Packet {
	p := q.head
	if p == nil {
		return nil
	}
	q.head = p.Next
	if q.tail == p {
		q.tail = nil
	}
	p.Next = nil
	q.bytes -= p.Len
	q.pkts--
	return p
}

func (q *fifoQueue) reset() {
	for q.head != nil {
		p := q.head
		q.head = p.Next
		Recycle(p)
	}
	q.tail = nil
	q.bytes = 0
	q.pkts = 0
}

// Link models one direction of the provisioned line: a work-conserving serial
// server at bps with a fixed one-way propagation delay.
type Link struct {
	dir       Direction
	bps       int64
	prop      Time
	busyUntil Time
	idle      bool // true once the current transmission has completed
	eng       *Engine
	// sojourn accounting for packets crossing this link's upstream queue
	hist *Histogram
}

func NewLink(dir Direction, bps int64, prop Time) *Link {
	return &Link{dir: dir, bps: bps, prop: prop, idle: true, hist: NewHistogram()}
}

func (l *Link) setRate(bps int64, now Time) {
	// keep already-scheduled transmissions; the new rate applies to the next
	// pull, which bounds the delay spike on sudden rate cuts.
	if bps <= 0 {
		bps = 1
	}
	l.bps = bps
}

// tryPull asks the feeding scheduler/queue for the next packet and, if one is
// available, transmits it. Called when the link goes idle or new work arrives.
func (l *Link) tryPull(now Time) {
	// self-heal: if the recorded transmission has already finished but the
	// idle flag was not reset (e.g. a LinkFree event was superseded), recover.
	if !l.idle && l.busyUntil <= now {
		l.idle = true
	}
	if !l.idle {
		return
	}
	var p *Packet
	if l.dir == Up {
		p = l.eng.sched.pull(now)
	} else {
		p = l.eng.opQ.pop()
	}
	if p == nil {
		return
	}
	l.idle = false
	wire := WireTime(p.Len, l.bps)
	l.busyUntil = now + wire
	// queue sojourn ends now
	var enq Time
	if l.dir == Up {
		enq = p.EnqTime
	} else {
		enq = p.SendTime // operator FIFO enqueue timestamp reuses SendTime
	}
	if d := now - enq; d >= 0 {
		l.hist.Add(d)
		if l.dir == Up {
			l.eng.histQ.Add(d)
			if f := l.eng.flow(p.FlowID); f != nil {
				f.ensureHist()
				f.Stats.QDelayHist.Add(d)
			}
			l.eng.stats.recordSojourn(d)
		} else {
			l.eng.histDL.Add(d)
			if f := l.eng.flow(p.FlowID); f != nil {
				f.ensureHist()
				f.Stats.OWDHist.Add(d)
			}
		}
	}
	l.eng.schedule(l.busyUntil+l.prop, EvLinkFree, p.FlowID, l.dir, 0)
	l.eng.deliver(p, now, wire)
}

func (e *Engine) linkFree(dir Direction) {
	link := e.upLink
	if dir == Down {
		link = e.downLink
	}
	link.idle = true
	link.busyUntil = e.now
	link.tryPull(e.now)
}
