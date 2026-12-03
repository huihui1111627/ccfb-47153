package sim

// TCP MSS and protocol constants (bytes).
const (
	MSS          = 1448
	TCPOptLen    = 12 // SACK/timestamp option when present
	ACKPktLen    = 40
	DefaultRWND  = 256 * 1024
	InitCwnd     = 10 * MSS
	InitRTO      = 1 * SEC
	MinRTO       = 200 * MS
	DelayedACKTO = 40 * MS
)

// newFlow constructs a flow with default sender/receiver state.
func newFlow(id int32, house int32, kind AppKind, trans Transport, dir Direction, start Time) *Flow {
	f := &Flow{
		ID: id, House: house, Kind: kind, Trans: trans, Dir: dir,
		Start: start, Alive: true,
		cwnd: InitCwnd, rwnd: DefaultRWND, rcvWnd: DefaultRWND,
		rto: InitRTO, srtt: 0,
		clampWnd: 0, dlSthresh: 0,
		band: 0, sparseBudget: 64 * 1024,
		slot: -1,
		ooo: make(map[int64]int, 4),
	}
	return f
}

// appWake handles EvAppWake: emit whatever the sender/app may emit now.
func (e *Engine) appWake(f *Flow) {
	now := e.now
	if !f.Alive {
		return
	}
	f.NextAppTx = 0 // consume the de-duplication guard for this wake
	if f.Trans == UDPLike {
		e.udpPulse(f, now)
		return
	}
	// TCP: a wake may be an RTO expiry (handled by its own event) or a
	// window/ACK-driven opportunity. A web flow returning from think time
	// refills its next page here.
	if f.WebFlow && f.AppRemain <= 0 && f.inFlight == 0 {
		e.refillWeb(f, now)
	}
	if f.rtoTimer != 0 && f.rtoTimer <= now && f.inFlight > 0 {
		e.rtoFire(f)
		return
	}
	e.tcpPush(f, now)
}

// ---- UDP-like applications: paced by the application itself ----

func (e *Engine) udpPulse(f *Flow, now Time) {
	if f.AppRemain <= 0 && f.Kind != AppGame && f.Kind != AppVideo {
		return
	}
	// one (possibly jittered) packet per pulse
	length := f.AppPktLen
	p := e.makeDataPacket(f, length, now)
	e.egressData(p, now)
	f.Stats.TxDataBytes += int64(length)

	next := now + f.AppInterval
	if f.AppJitter > 0 {
		next += Time(e.rng.Intn(int(2*f.AppJitter+1))) - f.AppJitter
	}
	f.NextAppTx = next
	e.scheduleApp(f, next)
}

// ---- TCP-like sender ----

func (e *Engine) tcpPush(f *Flow, now Time) {
	if !f.Alive || f.Trans != TCPLike {
		return
	}
	// retransmit due
	if f.rtoTimer != 0 && f.rtoTimer <= now {
		e.rtoFire(f)
		return
	}
	for {
		// window check
		w := f.effWnd()
		if f.inFlight+MSS > w {
			break
		}
		// application demand
		if f.AppRemain <= 0 {
			break
		}
		length := MSS
		if f.AppRemain < int64(MSS) {
			length = int(f.AppRemain)
		}
		p := e.makeDataPacket(f, length, now)
		f.AppRemain -= int64(length)
		f.sndNxt += int64(length)
		f.inFlight += int64(length)
		ent := newEntry(p.Seq, length, now)
		f.out.pushBack(ent)
		f.Stats.TxDataBytes += int64(length)
		e.egressData(p, now)
	}
	// resync RTO: armed whenever data is outstanding, disarmed when drained
	if f.inFlight > 0 {
		e.armRTO(f, now)
	} else {
		f.rtoTimer = 0
		f.rtoVer++
	}
	// A sender with demand but no outstanding data must always have a wake
	// event, otherwise a lost ACK clock stalls it forever. Web flows wait out
	// their think time first; everyone else uses an RTO-spaced probe.
	if f.inFlight == 0 && f.AppRemain > 0 {
		if f.WebFlow {
			// rare: page already refilled but no wake pending
			e.scheduleApp(f, now+maxT(f.rto, MinRTO))
		} else {
			e.scheduleApp(f, now+maxT(f.rto, MinRTO))
		}
	}
	if f.AppRemain <= 0 && f.inFlight == 0 && f.WebFlow {
		// schedule the think-time wake; the page is refilled when it fires
		next := now + f.ThinkMean/2 + e.rng.Exp(f.ThinkMean/2)
		e.scheduleApp(f, next)
	}
}

// armRTO (re)schedules the retransmission timer using the current RTO.
func (e *Engine) armRTO(f *Flow, now Time) {
	f.rtoVer++
	f.rtoTimer = now + f.rto
	e.schedule(f.rtoTimer, EvRTO, f.ID, f.Dir, f.rtoVer)
}

func (e *Engine) refillWeb(f *Flow, now Time) {
	if !f.WebFlow || f.AppRemain > 0 || f.inFlight > 0 {
		return
	}
	size := int64(20*1024) + int64(e.rng.Exp(Time(f.PageMean)))
	if size > 2*1024*1024 {
		size = 2 * 1024 * 1024
	}
	f.AppRemain = size
}

// makeDataPacket builds a data packet with protocol flags.
func (e *Engine) makeDataPacket(f *Flow, length int, now Time) *Packet {
	p := NewPacket()
	p.FlowID = f.ID
	p.Dir = f.Dir
	p.Len = length + TCPHdrLen(f, false)
	p.Seq = f.sndNxt
	p.Ack = f.rcvNext
	p.SendTime = now
	p.EnqTime = now
	if f.ECT {
		p.Flags |= FlagECT
	}
	p.Flags |= FlagACK
	return p
}

// TCPHdrLen returns header overhead; occasional SACK/TS options inflate it and
// also make those ACKs un-filterable.
func TCPHdrLen(f *Flow, ackOnly bool) int {
	h := 20
	if ackOnly && f.ID%7 == 3 {
		h += TCPOptLen // timestamp option on a deterministic subset
	}
	return h
}

// rtoFire handles the retransmission timer.
func (e *Engine) rtoFire(f *Flow) {
	now := e.now
	if f.out.empty() {
		f.rtoTimer = 0
		return
	}
	ent := f.out.head
	// cwnd collapse to one segment, RTO backoff
	f.cwnd = MSS
	f.backoff++
	f.rto = f.rto * 2
	if f.rto > 3*SEC {
		f.rto = 3 * SEC
	}
	ent.sentAt = now
	ent.retrans = true
	p := NewPacket()
	p.FlowID = f.ID
	p.Dir = f.Dir
	p.Len = ent.len + TCPHdrLen(f, false)
	p.Seq = ent.seq
	p.Ack = f.rcvNext
	p.SendTime = now
	p.EnqTime = now
	p.Flags |= FlagACK
	if f.ECT {
		p.Flags |= FlagECT
	}
	f.dupAck = 0
	e.egressData(p, now)
	e.armRTO(f, now)
}

// onACK processes an arriving ACK packet at the sender (data travels f.Dir,
// this ACK travels the opposite direction).
func (e *Engine) onACK(f *Flow, p *Packet) {
	now := e.now
	f.lastACKed = p.Ack
	if p.RWnd > 0 {
		f.rwnd = p.RWnd // peer's advertised window
	}

	// ECN reaction: ECE says the receiver saw a CE mark. Cut cwnd once per RTT,
	// never drop data.
	if p.HasECE() && f.ectReactionAllowed(now) {
		f.ecnSeen = true
		f.lastCwndCut = now
		f.cwnd -= f.cwnd / 10
		if f.cwnd < MSS {
			f.cwnd = MSS
		}
		if f.dlSthresh == 0 || f.cwnd < f.dlSthresh {
			f.dlSthresh = f.cwnd
		}
	}

	if p.Ack <= f.sndUna {
		// duplicate / old ACK
		if p.Ack == f.sndUna && f.inFlight > 0 {
			f.dupAck++
			if f.dupAck >= 3 {
				e.fastRetransmit(f, now)
			}
		}
		return
	}

	// new cumulative ACK: clear outstanding, measure RTT, grow cwnd
	acked, rtt, have := f.out.removeAcked(p.Ack, now)
	if have && rtt > 0 {
		e.updateRTT(f, rtt)
	}
	f.sndUna = p.Ack
	f.inFlight -= int64(acked)
	if f.inFlight < 0 {
		f.inFlight = 0
	}
	f.dupAck = 0
	f.backoff = 0
	f.rto = f.srtt + 4*f.rttvar
	if f.rto < MinRTO {
		f.rto = MinRTO
	}
	// window growth: slow start below ssthresh, congestion avoidance above
	if f.dlSthresh == 0 || f.cwnd < f.dlSthresh {
		f.cwnd += int64(acked)
	} else {
		f.cwnd += MSS * int64(acked) / f.cwnd
		if f.cwnd < MSS {
			f.cwnd = MSS
		}
	}
	if f.cwnd > 4*1024*1024 {
		f.cwnd = 4 * 1024 * 1024
	}
	// disarm RTO if fully acked; otherwise leave the running timer in place
	// (its deadline uses the RTO sampled when it was armed, like Linux).
	if f.inFlight == 0 {
		f.rtoTimer = 0
		f.rtoVer++
	}
	e.tcpPush(f, now)
}

func (f *Flow) ectReactionAllowed(now Time) bool {
	return now-f.lastCwndCut >= maxT(f.srtt, MS)
}

func maxT(a, b Time) Time {
	if a > b {
		return a
	}
	return b
}

func (e *Engine) updateRTT(f *Flow, sample Time) {
	if f.srtt == 0 {
		f.srtt = sample
		f.rttvar = sample / 2
		return
	}
	// RFC6298 style
	delta := sample - f.srtt
	if delta < 0 {
		delta = -delta
	}
	f.rttvar = (3*f.rttvar + delta) / 4
	f.srtt = (7*f.srtt + sample) / 8
}

// fastRetransmit handles 3 duplicate ACKs: halve cwnd, retransmit head.
func (e *Engine) fastRetransmit(f *Flow, now Time) {
	if f.out.empty() {
		return
	}
	f.dupAck = 0
	f.dlSthresh = f.cwnd / 2
	if f.dlSthresh < 2*MSS {
		f.dlSthresh = 2 * MSS
	}
	f.cwnd = f.dlSthresh
	if f.cwnd < MSS {
		f.cwnd = MSS
	}
	ent := f.out.head
	ent.sentAt = now
	ent.retrans = true
	p := NewPacket()
	p.FlowID = f.ID
	p.Dir = f.Dir
	p.Len = ent.len + TCPHdrLen(f, false)
	p.Seq = ent.seq
	p.Ack = f.rcvNext
	p.SendTime = now
	p.EnqTime = now
	p.Flags |= FlagACK
	if f.ECT {
		p.Flags |= FlagECT
	}
	e.egressData(p, now)
}
