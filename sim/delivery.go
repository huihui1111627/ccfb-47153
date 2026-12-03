package sim

// egressData hands a sender-side data packet to the appropriate queue.
// Uplink data enters the managed scheduler; downlink data crosses the
// operator-side FIFO first.
func (e *Engine) egressData(p *Packet, now Time) {
	f := e.flow(p.FlowID)
	if f == nil {
		Recycle(p)
		return
	}
	f.Stats.PacketsTx++
	f.Stats.LastActive = now
	if p.Dir == Up {
		// cell-accounted line estimate for the UI comparison
		e.stats.UpWireTime += WireTime(p.Len, e.upLink.bps)
		e.stats.UpNaiveTime += NaiveTime(p.Len, e.upLink.bps)
		e.stats.UpWireBytes += int64(WireLen(p.Len))
		e.stats.UpNaiveBytes += int64(p.Len)
		f.Stats.WireBytes += int64(WireLen(p.Len))
		f.Stats.NaiveBytes += int64(p.Len)
		e.sched.enqueue(e, p, now)
		return
	}
	// downlink: operator FIFO (the bufferbloat source local control targets)
	e.stats.DownWireTime += WireTime(p.Len, e.downLink.bps)
	e.stats.DownNaive += NaiveTime(p.Len, e.downLink.bps)
	e.stats.DnWireBytes += int64(WireLen(p.Len))
	e.stats.DnNaiveBytes += int64(p.Len)
	p.SendTime = now // operator FIFO enqueue timestamp
	if !e.opQ.push(p) {
		e.stats.OperatorDrops++
		e.onSchedulerDrop(p, now, false)
		Recycle(p)
		return
	}
	e.downLink.tryPull(now)
}

// egressACK emits an ACK packet in the reverse direction.
func (e *Engine) egressACK(p *Packet, now Time) {
	f := e.flow(p.FlowID)
	if f == nil {
		Recycle(p)
		return
	}
	f.Stats.PacketsTx++
	if p.Dir == Up {
		e.stats.UpWireTime += WireTime(p.Len, e.upLink.bps)
		e.stats.UpNaiveTime += NaiveTime(p.Len, e.upLink.bps)
		e.stats.UpWireBytes += int64(WireLen(p.Len))
		e.stats.UpNaiveBytes += int64(p.Len)
		f.Stats.WireBytes += int64(WireLen(p.Len))
		f.Stats.NaiveBytes += int64(p.Len)
		e.sched.enqueue(e, p, now)
		return
	}
	// ACK for an uplink flow goes downlink through the operator FIFO.
	e.stats.DnWireBytes += int64(WireLen(p.Len))
	e.stats.DnNaiveBytes += int64(p.Len)
	p.SendTime = now
	if !e.opQ.push(p) {
		e.stats.OperatorDrops++
		Recycle(p)
		return
	}
	e.downLink.tryPull(now)
}

// deliver is called when a packet has crossed its link and the propagation
// delay.
func (e *Engine) deliver(p *Packet, now Time, wire Time) {
	f := e.flow(p.FlowID)
	if f == nil || !f.Alive {
		Recycle(p)
		return
	}
	if p.Dir == Down && e.dlCtrl != nil {
		// feed the local downlink controller's one-way-delay estimator
		e.dlCtrl.observe(f, p, now)
	}
	if p.IsPureACK() {
		// ACK for f's data direction: sender-side processing
		e.onACK(f, p)
		Recycle(p)
		return
	}
	// data packet
	e.onData(f, p)
	Recycle(p)
}

// onSchedulerDrop reacts to a packet loss: ECT-capable packets are supposed to
// be marked, so a drop here means a non-ECT flow; notify its sender.
func (e *Engine) onSchedulerDrop(p *Packet, now Time, byCoDel bool) {
	e.stats.recordDrop(byCoDel)
	f := e.flow(p.FlowID)
	if f == nil {
		return
	}
	f.Stats.Dropped++
	if f.Trans == TCPLike && !p.IsPureACK() {
		// loss reaction at the sender: multiplicative decrease on next wake
		if f.dlSthresh == 0 {
			f.dlSthresh = f.cwnd / 2
		}
		f.cwnd /= 2
		if f.cwnd < MSS {
			f.cwnd = MSS
		}
		// always guarantee a wake so a lost segment is retransmitted even if
		// the ACK clock is interrupted by ACK filtering or further drops.
		if f.rtoTimer == 0 {
			f.rtoVer++
			f.rtoTimer = now + maxT(f.rto, MinRTO)
			e.schedule(f.rtoTimer, EvRTO, f.ID, f.Dir, f.rtoVer)
		}
	}
}
