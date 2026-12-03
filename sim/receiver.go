package sim

// onData delivers a data packet to its receiver. In-order segments are
// delivered immediately; out-of-order segments are scoreboarded and trigger a
// duplicate ACK. CE marks are remembered and echoed on the next ACK as ECE.
func (e *Engine) onData(f *Flow, p *Packet) {
	now := e.now
	f.ensureHist()
	f.Stats.PacketsRx++

	// CE echo latch: any marked segment makes the next ACK carry ECE.
	ceEcho := p.MarkedCE()

	// already delivered?
	if p.Seq < f.rcvNext {
		e.sendACK(f, now, ceEcho, true)
		return
	}

	if p.Seq == f.rcvNext {
		dataLen := p.Len - TCPHdrLen(f, false)
		if dataLen <= 0 {
			dataLen = 0
		}
		f.rcvNext += int64(dataLen)
		f.Stats.RxDataBytes += int64(dataLen)
		e.stats.houseDelivery(f.House, f.Dir, int64(dataLen))
		// resolve scoreboard chain
		for {
			if l, ok := f.ooo[f.rcvNext]; ok {
				delete(f.ooo, f.rcvNext)
				f.rcvNext += int64(l)
				f.Stats.RxDataBytes += int64(l)
				e.stats.houseDelivery(f.House, f.Dir, int64(l))
				continue
			}
			break
		}
	} else {
		// out of order: record and dup-ACK
		dataLen := p.Len - TCPHdrLen(f, false)
		if dataLen > 0 {
			f.ooo[p.Seq] = dataLen
		}
	}

	// delayed ACK: every second full segment, or after a 40ms timer
	if f.delayedAck == 0 {
		f.ackVersion++
		f.delayedAck = now + DelayedACKTO
		e.schedule(f.delayedAck, EvDelayACK, f.ID, f.Dir, f.ackVersion)
	}
	// OOO or CE: answer immediately
	if p.Seq != f.rcvNext || ceEcho {
		e.sendACK(f, now, ceEcho, true)
	}
}

// sendDelayedACK is the timer callback.
func (e *Engine) sendDelayedACK(f *Flow) {
	f.delayedAck = 0
	e.sendACK(f, e.now, f.ecnSeen, false)
}

// sendACK builds and emits a pure cumulative ACK in the reverse direction.
func (e *Engine) sendACK(f *Flow, now Time, ece bool, immediate bool) {
	f.ackVersion++
	f.delayedAck = 0
	p := NewPacket()
	p.FlowID = f.ID
	dir := Up
	if f.Dir == Up {
		dir = Down
	}
	p.Dir = Direction(dir)
	p.Len = ACKPktLen
	p.Seq = f.sndNxt
	p.Ack = f.rcvNext
	p.Flags = FlagACK | FlagPureACK
	p.SendTime = now
	p.EnqTime = now
	if f.ID%7 == 3 {
		// deterministic subset carries a timestamp option: filter must keep it
		p.Flags |= FlagTS
		p.Len += TCPOptLen
	}
	if ece || f.ecnSeen {
		p.Flags |= FlagECE
		f.ecnSeen = false
	}
	// downlink flows' ACKs travel uplink; local control may shrink rwnd there
	if f.Dir == Down && e.dlCtrl != nil {
		p.RWnd = e.dlCtrl.advertisedWindow(f, now)
	} else {
		p.RWnd = f.rcvWnd
	}
	e.egressACK(p, now)
}
