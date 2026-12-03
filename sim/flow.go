package sim

// sendEntry is one outstanding data segment on the sender side. Entries form
// a singly linked list ordered by sequence number.
type sendEntry struct {
	seq      int64
	len      int
	sentAt   Time
	retrans  bool
	next     *sendEntry
}

var entryFree []*sendEntry

func newEntry(seq int64, length int, now Time) *sendEntry {
	if n := len(entryFree); n > 0 {
		e := entryFree[n-1]
		entryFree = entryFree[:n-1]
		*e = sendEntry{seq: seq, len: length, sentAt: now}
		return e
	}
	return &sendEntry{seq: seq, len: length, sentAt: now}
}

func freeEntry(e *sendEntry) {
	entryFree = append(entryFree, e)
}

// sendList: head..tail ordered by seq, unique sequences.
type sendList struct {
	head *sendEntry
	tail *sendEntry
}

func (l *sendList) pushBack(e *sendEntry) {
	e.next = nil
	if l.tail != nil {
		l.tail.next = e
	} else {
		l.head = e
	}
	l.tail = e
}

func (l *sendList) empty() bool { return l.head == nil }

// removeAcked detaches and frees every entry with seq+len <= ack.
// Returns number of bytes newly acknowledged and (if present) the RTT sample
// taken from the oldest acked entry.
func (l *sendList) removeAcked(ack int64, now Time) (bytes int, rtt Time, haveRTT bool) {
	for l.head != nil && l.head.seq+int64(l.head.len) <= ack {
		e := l.head
		bytes += e.len
		if !haveRTT {
			rtt = now - e.sentAt
			if rtt < 0 {
				rtt = 0
			}
			haveRTT = true
		}
		l.head = e.next
		if l.tail == e {
			l.tail = nil
		}
		freeEntry(e)
	}
	return
}

// findSeq returns the entry starting at seq or nil.
func (l *sendList) findSeq(seq int64) *sendEntry {
	for e := l.head; e != nil; e = e.next {
		if e.seq == seq {
			return e
		}
		if e.seq > seq {
			return nil
		}
	}
	return nil
}

// Flow bundles application demand, a TCP-like sender/receiver pair, scheduler
// bookkeeping and per-flow statistics.
type Flow struct {
	ID    int32
	House int32
	Kind  AppKind
	Trans Transport
	Dir   Direction // data direction (ACKs travel the opposite way)
	ECT   bool

	// lifecycle
	Start Time
	End   Time // 0 = open ended / driven by app events
	Alive bool

	// application demand
	AppRemain   int64 // bytes the application still wants to send (TCP bulk/web)
	AppInterval Time  // UDP inter-packet spacing
	AppPktLen   int   // UDP packet size
	AppJitter   Time
	NextAppTx   Time // next time the application may produce data
	WebFlow     bool // short transfer followed by think time, then a new one
	ThinkMean   Time
	PageMean    int64

	// ---- TCP-like sender ----
	sndNxt    int64
	sndUna    int64
	cwnd      int64 // congestion window, bytes
	rwnd      int64 // peer advertised receive window
	inFlight  int64
	out       sendList
	dupAck    int32
	lastAck   int64
	srtt      Time
	rttvar    Time
	rto       Time
	backoff   int32
	rtoTimer  Time // deadline of the current RTO timer, 0 = unarmed
	rtoVer    int64
	lastCwndCut Time // rate-limit CE reactions to at most one per ~RTT
	ecnSeen   bool

	// ---- TCP-like receiver ----
	rcvNext   int64 // in-order deliver point
	rcvWnd    int64 // local receive buffer
	ooo       map[int64]int // seq -> len of out-of-order segments (small scale)
	delayedAck Time // pending delayed-ACK deadline, 0 = none
	ackVersion int64
	lastACKed  int64

	// ---- downlink local control (only meaningful for Dir==Down) ----
	clampWnd   int64 // current locally imposed window; 0 = no clamp active
	dlSthresh  int64 // slow-start style threshold for the clamp controller
	dlLastCut  Time
	baseRTT    Time
	owdEWMA    Time

	// ---- scheduler bookkeeping (smart mode) ----
	qHead    *Packet
	qTail    *Packet
	qBytes   int
	qPkts    int
	deficit  int
	band     int // 0 = sparse/priority band, 1 = regular
	sparseBudget int64
	slot     int // flow-table slot assigned to this flow

	// ---- cumulative statistics ----
	Stats FlowStats
}

// FlowStats holds cumulative counters for a flow.
type FlowStats struct {
	TxDataBytes   int64 // data handed to the egress by the sender
	RxDataBytes   int64 // data delivered in order to the receiver
	WireBytes     int64 // cell-rounded bytes actually scheduled on the line
	NaiveBytes    int64 // raw bytes (length-only accounting)
	PacketsTx     int64
	PacketsRx     int64
	Dropped       int64
	Marked        int64
	AckFiltered   int64 // pure ACKs suppressed by ACK filtering
	AckFilteredWire int64 // line bytes saved by those suppressions
	QDelayHist    *Histogram
	OWDHist       *Histogram
	LastActive    Time
	RecentTxBytes int64 // since the last stats tick
}

func (f *Flow) ensureHist() {
	if f.Stats.QDelayHist == nil {
		f.Stats.QDelayHist = NewHistogram()
		f.Stats.OWDHist = NewHistogram()
	}
}

func (f *Flow) qPush(p *Packet) {
	p.Next = nil
	if f.qTail != nil {
		f.qTail.Next = p
	} else {
		f.qHead = p
	}
	f.qTail = p
	f.qBytes += p.Len
	f.qPkts++
}

func (f *Flow) qPop() *Packet {
	p := f.qHead
	if p == nil {
		return nil
	}
	f.qHead = p.Next
	if f.qTail == p {
		f.qTail = nil
	}
	p.Next = nil
	f.qBytes -= p.Len
	f.qPkts--
	return p
}

func (f *Flow) qRemove(pred, p *Packet) {
	if pred == nil {
		f.qHead = p.Next
	} else {
		pred.Next = p.Next
	}
	if f.qTail == p {
		f.qTail = pred
	}
	f.qBytes -= p.Len
	f.qPkts--
}

// effective window in bytes
func (f *Flow) effWnd() int64 {
	w := f.cwnd
	if f.rwnd > 0 && f.rwnd < w {
		w = f.rwnd
	}
	return w
}

// IsECT reports whether the flow negotiates ECN.
func (f *Flow) IsECT() bool { return f.ECT }

// Diagnostics accessors (used by tooling outside the package).
func (f *Flow) Cwnd() int64     { return f.cwnd }
func (f *Flow) RWnd() int64     { return f.rwnd }
func (f *Flow) InFlight() int64 { return f.inFlight }
func (f *Flow) SRTT() Time      { return f.srtt }
func (f *Flow) QPkts() int      { return f.qPkts }
func (f *Flow) Slot() int       { return f.slot }
func (f *Flow) TransString() string {
	if f.Trans == UDPLike {
		return "udp"
	}
	return "tcp"
}
