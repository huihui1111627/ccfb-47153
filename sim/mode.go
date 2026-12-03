package sim

// SetMode switches the uplink discipline at runtime (the webpage toggle).
// Queued packets are moved across without being counted as drops: smart->FIFO
// drains per-flow queues in service order; FIFO->smart re-enqueues so the new
// scheduler can re-classify them.
func (e *Engine) SetMode(mode SchedulerMode, now Time) {
	if e.sched.Mode() == mode {
		return
	}
	old := e.sched
	if mode == ModeFIFO {
		fs := newFIFOScheduler(e.Cfg.FIFOCapBytes)
		// drain smart per-flow queues band-by-band, oldest first
		if sm, ok := old.(*smartScheduler); ok {
			for _, band := range []int{0, 1} {
				for {
					p := sm.drrPull(band, now)
					if p == nil {
						break
					}
					p.EnqTime = now
					if !fs.q.push(p) {
						e.onSchedulerDrop(p, now, false)
						Recycle(p)
					}
				}
			}
			// any packets not reached by the active lists
			for _, f := range e.flows {
				if f == nil {
					continue
				}
				for f.qHead != nil {
					p := f.qPop()
					p.EnqTime = now
					if !fs.q.push(p) {
						e.onSchedulerDrop(p, now, false)
						Recycle(p)
					}
				}
				f.deficit = 0
			}
		}
		e.sched = fs
	} else {
		sm := newSmartScheduler(e)
		if fs, ok := old.(*fifoScheduler); ok {
			for {
				p := fs.q.pop()
				if p == nil {
					break
				}
				sm.enqueue(e, p, now)
			}
		}
		e.sched = sm
	}
	// downlink local control follows the mode
	if mode == ModeSmart && e.dlCtrl == nil {
		e.dlCtrl = newDownController(e)
		e.Cfg.WebControl = true
		e.Cfg.EnableACKFilter = true
	}
	if mode == ModeFIFO {
		e.dlCtrl = nil
		e.Cfg.WebControl = false
		e.Cfg.EnableACKFilter = false
	}
	e.upLink.tryPull(now)
}
