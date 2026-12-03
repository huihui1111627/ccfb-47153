package sim

// TickInterval is the wall/virtual time between stats snapshots.
const TickInterval = 100 * MS

// onTick handles periodic stats rotation and downlink control.
func (e *Engine) onTick(ev *Event) {
	now := e.now
	if e.dlCtrl != nil {
		e.dlCtrl.onTick(now)
	}
	// flow-table pressure refresh
	if sm, ok := e.sched.(*smartScheduler); ok {
		e.stats.OverflowNow = int64(len(sm.overflow))
		e.stats.OverflowMax = sm.maxOverflow
		var ovBytes int64
		for _, id := range sm.overflow {
			if of := e.flow(id); of != nil {
				ovBytes += int64(of.qBytes)
			}
		}
		e.stats.OverflowBytes = ovBytes
		e.stats.AckFiltered = sm.ackFiltered
		e.stats.AckFilteredWire = sm.ackFilteredWire
	}
	// expire the post-rate-cut observation window after 2s
	if e.stats.lastCut > 0 && now-e.stats.lastCut > 2*SEC {
		e.stats.lastCut = 0
	}
	// per-flow recent activity and fairness over the last interval
	for _, f := range e.flows {
		if f == nil {
			continue
		}
		f.Stats.RecentTxBytes = f.Stats.TxDataBytes
	}
	snap := e.buildSnapshot(now)
	e.stats.tickStart = now
	e.stats.intervalUp = 0
	e.stats.intervalDown = 0
	for i := range e.stats.intervalHouse {
		e.stats.intervalHouse[i] = 0
		e.stats.intervalHouseUp[i] = 0
		e.stats.intervalHouseDown[i] = 0
	}
	e.stats.intervalDrops = 0
	e.stats.intervalMarks = 0
	e.stats.intervalSojourn.Reset()
	e.stats.pushSnapshot(snap)
}
