package sim

// enqueue implements the smart path: per-flow queueing, pure-ACK filtering,
// hard per-flow cap and sparse-band bookkeeping.
func (s *smartScheduler) enqueue(e *Engine, p *Packet, now Time) {
	f := e.flow(p.FlowID)
	if f == nil {
		Recycle(p)
		return
	}
	s.assignSlot(f)
	p.EnqTime = now

	// --- per-flow hard cap protects against a single hog filling memory.
	// Pure ACKs bypass the cap (feedback channel, already thinned). An ECT
	// packet at the cap is CE-marked and still admitted, so ECN-capable flows
	// are signalled without loss; only non-ECT packets are tail-dropped.
	if !p.IsPureACK() && f.qBytes+p.Len > e.Cfg.PerFlowCap {
		if p.ECTCapable() {
			p.Flags |= FlagCE
			s.markCount++
			e.stats.recordMark(p, now)
			f.Stats.Marked++
		} else {
			e.onSchedulerDrop(p, now, false)
			Recycle(p)
			return
		}
	}

	// --- ACK filtering. A later pure cumulative ACK covers an earlier one.
	// ACKs carrying data, SYN/FIN, an ECE reaction or a timestamp option are
	// never filtered. We collect surviving packets and rebuild the whole queue,
	// recomputing counters from scratch — this keeps qBytes/qPkts always exact.
	filterable := e.Cfg.EnableACKFilter && p.IsPureACK() &&
		p.Flags&(FlagECE|FlagTS|FlagSYN|FlagFIN) == 0
	f.qPush(p)
	if filterable {
		kept := make([]*Packet, 0, f.qPkts)
		drop := make([]*Packet, 0, f.qPkts)
		savedWire := 0
		q := f.qHead
		for q != nil {
			next := q.Next
			if q == p {
				kept = append(kept, q) // the newest ACK always survives
			} else if q.IsPureACK() && q.Flags&(FlagECE|FlagTS|FlagSYN|FlagFIN) == 0 && q.Ack <= p.Ack {
				savedWire += WireLen(q.Len)
				f.Stats.AckFiltered++
				drop = append(drop, q) // detach first, recycle after rebuild
			} else {
				kept = append(kept, q)
			}
			q = next
		}
		// rebuild the linked list and counters from the surviving packets
		f.qHead, f.qTail, f.qBytes, f.qPkts = nil, nil, 0, 0
		for _, k := range kept {
			k.Next = nil
			if f.qTail != nil {
				f.qTail.Next = k
			} else {
				f.qHead = k
			}
			f.qTail = k
			f.qBytes += k.Len
			f.qPkts++
		}
		// only now return dropped packets to the pool, once the live list no
		// longer references them and no NewPacket can alias a queued node.
		for _, d := range drop {
			d.Next = nil
			Recycle(d)
		}
		if savedWire > 0 {
			s.ackFiltered++
			s.ackFilteredWire += int64(savedWire)
			f.Stats.AckFilteredWire += int64(savedWire)
		}
	}

	// --- sparse band accounting. Sporadic low-rate flows go first, but a flow
	// that sustains traffic above SparseBPS is demoted, so a bulk sender can
	// never camp in the priority band.
	if f.band == 0 {
		f.sparseBudget -= int64(WireLen(p.Len))
		if f.sparseBudget <= 0 {
			rateBPS := f.Stats.WireBytes * 8 / max64(int64(now-f.Start)/int64(SEC), 1)
			if f.Kind == AppBulk || f.Kind == AppVideo || rateBPS > e.Cfg.SparseBPS {
				f.band = 1
			} else {
				f.sparseBudget = 64 * 1024 // still genuinely sparse
			}
		}
	}

	e.upLink.tryPull(now)
}

// pull implements DRR across the two bands with CoDel sojourn control on the
// dequeue stream.
func (s *smartScheduler) pull(now Time) *Packet {
	s.resyncLists()
	for {
		var p *Packet
		// band 0 (sparse) is always served first; each member is quantum-limited
		// per round so it can only earn bounded priority.
		p = s.drrPull(0, now)
		if p == nil {
			p = s.drrPull(1, now)
		}
		if p == nil {
			return nil
		}
		out := s.codel(p, now)
		if out != nil {
			return out
		}
		// codel dropped the packet; loop and try another
	}
}

// anyQueued reports whether any flow currently holds queued packets.
func (s *smartScheduler) anyQueued() bool {
	for _, f := range s.eng.flows {
		if f != nil && f.qPkts > 0 && f.qHead != nil {
			return true
		}
	}
	return false
}

// resyncLists rebuilds the DRR active lists from the actual per-flow queue
// state. It is the single source of truth for list membership, run before a
// pull whenever the scheduler is idle despite queued packets.
func (s *smartScheduler) resyncLists() {
	for i := range s.inList {
		s.inList[i] = false
	}
	s.active0 = s.active0[:0]
	s.active1 = s.active1[:0]
	ovSlot := len(s.slots)
	ovBand0, ovBand1 := false, false
	for _, f := range s.eng.flows {
		if f == nil || f.qPkts == 0 || f.qHead == nil {
			continue
		}
		slot := f.slot
		if slot == overflowSlot {
			if f.band == 0 {
				ovBand0 = true
			} else {
				ovBand1 = true
			}
			continue
		}
		if slot < 0 {
			continue
		}
		if f.band == 0 {
			if !s.inList[slot] {
				s.active0 = append(s.active0, int32(slot))
				s.inList[slot] = true
			}
		} else {
			if !s.inList[slot] {
				s.active1 = append(s.active1, int32(slot))
				s.inList[slot] = true
			}
		}
	}
	if ovBand0 {
		s.active0 = append(s.active0, int32(ovSlot))
		s.inList[ovSlot] = true
	}
	if ovBand1 {
		s.active1 = append(s.active1, int32(ovSlot))
		s.inList[ovSlot] = true
	}
	if s.cur0 >= len(s.active0) {
		s.cur0 = 0
	}
	if s.cur1 >= len(s.active1) {
		s.cur1 = 0
	}
}

// drrPull serves one packet from a DRR band, handling both regular slots and
// the overflow pseudo-slot (round-robin among all overflow flows).
func (s *smartScheduler) drrPull(band int, now Time) *Packet {
	active := s.active1
	cur := &s.cur1
	if band == 0 {
		active = s.active0
		cur = &s.cur0
	}
	n := len(active)
	if n == 0 {
		return nil
	}
	if *cur >= n {
		*cur = 0
	}
	for i := 0; i < n; i++ {
		idx := (*cur + i) % n
		slot := int(active[idx])
		if slot == len(s.slots) {
			if p := s.pullOverflow(band, now); p != nil {
				*cur = (idx + 1) % n
				return p
			}
			continue
		}
		f := s.flowAt(slot)
		if f == nil || f.qPkts == 0 || f.qHead == nil {
			continue
		}
		if f.deficit < minWirePkt {
			f.deficit = s.quantum
		}
		p := f.qPop()
		if p == nil {
			continue
		}
		f.deficit -= WireLen(p.Len)
		if f.qPkts == 0 || f.deficit < minWirePkt {
			// quantum exhausted or queue drained: advance the round pointer
			*cur = (idx + 1) % n
			f.deficit = 0
		} else {
			*cur = idx // same flow may continue next call
		}
		return p
	}
	return nil
}

// pullOverflow round-robins the flows sharing the overflow slot. Every flow
// receives the same quantum per visit, which bounds the unfairness a flow can
// suffer from losing its own accounting entry.
func (s *smartScheduler) pullOverflow(band int, now Time) *Packet {
	ovSlot := len(s.slots)
	if len(s.overflow) == 0 {
		s.deactivate(ovSlot, band)
		return nil
	}
	guard := 0
	for guard < len(s.overflow)+1 {
		guard++
		if s.ovCur >= len(s.overflow) {
			s.ovCur = 0
			s.ovDeficit = s.quantum
		}
		if s.ovDeficit < minWirePkt {
			s.ovDeficit = s.quantum
		}
		f := s.eng.flow(s.overflow[s.ovCur])
		if f == nil || f.qPkts == 0 || f.qHead == nil || f.band != band {
			s.ovCur++
			continue
		}
		p := f.qPop()
		if p == nil {
			s.ovCur++
			continue
		}
		s.ovDeficit -= WireLen(p.Len)
		if f.qPkts == 0 || s.ovDeficit < minWirePkt {
			s.ovCur++
			s.ovDeficit = 0
			if s.ovCur >= len(s.overflow) {
				s.ovCur = 0
			}
		}
		// deactivate the pseudo-slot if no overflow flow has queued packets
		anyQueued := false
		for _, id := range s.overflow {
			if of := s.eng.flow(id); of != nil && of.qPkts > 0 && of.band == band {
				anyQueued = true
				break
			}
		}
		if !anyQueued {
			s.deactivate(ovSlot, band)
		}
		return p
	}
	return nil
}

const minWirePkt = CellPayload

// codel applies the Controlled Delay AQM to the dequeued packet. Sojourn over
// target for a full interval triggers a signal: ECT-capable packets are marked
// (no loss), others are dropped. Short bursts never reach the interval.
func (s *smartScheduler) codel(p *Packet, now Time) *Packet {
	target := s.eng.Cfg.TargetQDelay
	interval := s.eng.Cfg.CoDelInterval
	sojourn := now - p.EnqTime

	if sojourn < target {
		// below target: reset the persistent-congestion timer with a grace
		// period so brief queue drains do not erase a standing queue's memory
		s.firstAbove = 0
		if s.dropping {
			// standard CoDel leave-dropping: one healthy interval
			if now-s.dropNext >= interval {
				s.dropping = false
				s.count = 0
			}
		}
		return p
	}

	// Pure ACKs are the feedback channel: dropping one stalls the sender's
	// clock. They are already thinned by ACK filtering, so never CoDel-drop or
	// mark them — let data packets absorb the congestion signal.
	if p.IsPureACK() {
		return p
	}

	if s.firstAbove == 0 {
		// first packet above target: deadline one interval into the future
		s.firstAbove = now
		s.dropNext = now + interval
		return p
	}
	if now < s.dropNext {
		return p // persistent condition not yet proven; short bursts pass
	}

	// persistent congestion established
	if p.ECTCapable() {
		p.Flags |= FlagCE
		s.markCount++
		s.eng.stats.recordMark(p, now)
		if f := s.eng.flow(p.FlowID); f != nil {
			f.Stats.Marked++
		}
		// marking continues on a tightening schedule while the queue stands
		s.dropping = true
		s.count++
		s.dropNext = now + interval/Time(1+s.count/16)
		return p
	}

	// non-ECT: drop on the same schedule
	s.dropping = true
	s.count++
	s.dropNext = now + interval/Time(1+s.count/16)
	s.dropCount++
	s.eng.onSchedulerDrop(p, now, true)
	Recycle(p)
	return nil // caller pulls the next packet
}
