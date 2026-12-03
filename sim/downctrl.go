package sim

// downController implements the local downlink queue control. The operator's
// downlink FIFO sits outside our administrative control, but the receiver
// window advertised in the ACKs clocking a download is decided on the CPE. By
// shrinking that window when measured queueing delay exceeds target, the
// operator queue drains and queuing moves to a controlled, short state.
type downController struct {
	eng        *Engine
	lastCtrl   Time
	ctrlPeriod Time
	target     Time
}

// dlMinWindow is the floor below which a clamp is never pushed: enough for a
// few segments so latency-sensitive behaviour and ACK clocking survive noise.
const dlMinWindow = 8 * MSS

func newDownController(e *Engine) *downController {
	return &downController{
		eng:        e,
		ctrlPeriod: 100 * MS,
		target:     e.Cfg.TargetQDelay,
	}
}

// observe is called for every downlink data packet delivered locally.
func (d *downController) observe(f *Flow, p *Packet, now Time) {
	if f.Dir != Down || p.IsPureACK() {
		return
	}
	// One-way delay from sender enqueue to local delivery includes propagation
	// plus operator-FIFO queueing. Track the minimum as the propagation+serve
	// baseline; anything above it is standing queue.
	owd := now - p.SendTime
	if owd < 0 {
		owd = 0
	}
	if f.baseRTT == 0 || owd < f.baseRTT {
		f.baseRTT = owd
	}
	q := owd - f.baseRTT
	if q < 0 {
		q = 0
	}
	if f.owdEWMA == 0 {
		f.owdEWMA = q
	} else {
		// slow EWMA so a single jittery sample cannot trigger a window cut
		f.owdEWMA = (f.owdEWMA*7 + q) / 8
	}
	d.eng.stats.DLLastQDelay = f.owdEWMA
}

// advertisedWindow returns the receiver window to put on an uplink ACK.
func (d *downController) advertisedWindow(f *Flow, now Time) int64 {
	if f.Dir != Down {
		return f.rcvWnd
	}
	if f.Kind == AppGame || f.Kind == AppVideo {
		return f.rcvWnd // latency-sensitive low-rate flows are never throttled
	}
	if f.clampWnd == 0 {
		return f.rcvWnd
	}
	if f.clampWnd > f.rcvWnd {
		return f.rcvWnd
	}
	return f.clampWnd
}

// onTick runs the periodic control law for every down flow.
func (d *downController) onTick(now Time) {
	if now-d.lastCtrl < d.ctrlPeriod {
		return
	}
	d.lastCtrl = now
	bps := d.eng.downLink.bps
	for _, f := range d.eng.flows {
		if f == nil || !f.Alive || f.Dir != Down {
			continue
		}
		if f.Kind == AppGame || f.Kind == AppVideo {
			continue
		}
		rtt := maxT(f.srtt, 20*MS)
		bdp := bps * int64(rtt) / (8 * int64(SEC))
		if bdp < 2*MSS {
			bdp = 2 * MSS
		}
		if f.clampWnd == 0 {
			// slow-start: begin at 2 BDP and grow until the queue shows
			f.clampWnd = bdp * 2
			f.dlSthresh = bdp
			continue
		}
		q := f.owdEWMA
		// require the baseline to be meaningful before reacting
		if f.baseRTT == 0 {
			continue
		}
		switch {
		case q > d.target*2:
			// clear, sustained overshoot: multiplicative decrease, rate-limited
			// to at most once per RTT so noise cannot collapse the window.
			if now-f.dlLastCut >= rtt {
				f.dlLastCut = now
				f.clampWnd = f.clampWnd * 7 / 8
				if f.clampWnd < dlMinWindow {
					f.clampWnd = dlMinWindow
				}
				d.eng.stats.DLCutEvents++
			}
		case q > d.target:
			// mild overshoot: hold the window rather than oscillating
			continue
		default:
			// healthy: additive increase to probe spare capacity
			f.clampWnd += MSS
			limit := bdp * 4
			if limit > f.rcvWnd {
				limit = f.rcvWnd
			}
			if f.clampWnd > limit {
				f.clampWnd = limit
			}
		}
	}
	d.accountCost(now)
}

// accountCost charges the downlink capacity the controller deliberately
// leaves unused. A flow only pays while its advertised window is clamped below
// the natural receive window; the per-flow cost is the clamped share of the
// period's capacity that was not delivered.
func (d *downController) accountCost(now Time) {
	period := d.ctrlPeriod
	capBytes := d.eng.downLink.bps * int64(period) / (8 * int64(SEC))
	clamped, total := 0, 0
	for _, f := range d.eng.flows {
		if f == nil || !f.Alive || f.Dir != Down {
			continue
		}
		if f.Kind == AppGame || f.Kind == AppVideo {
			continue
		}
		total++
		if f.clampWnd != 0 && f.clampWnd < f.rcvWnd {
			clamped++
		}
	}
	if total == 0 || clamped == 0 {
		return
	}
	delivered := d.eng.stats.intervalDown
	unused := capBytes - delivered
	if unused <= 0 {
		return
	}
	// attribute the unused share to the fraction of flows under active clamp
	d.eng.stats.DLCostBytes += unused * int64(clamped) / int64(total)
	d.eng.stats.DLCostWindow += period
}

func (d *downController) onRateChange(now Time) {
	// rate cut: keep existing clamps but never above a few BDP at the new rate,
	// applied on the next tick so the operator FIFO cannot build a spike.
	bps := d.eng.downLink.bps
	for _, f := range d.eng.flows {
		if f == nil || !f.Alive || f.Dir != Down {
			continue
		}
		if f.Kind == AppGame || f.Kind == AppVideo {
			continue
		}
		rtt := maxT(f.srtt, 20*MS)
		bdp := bps * int64(rtt) / (8 * int64(SEC))
		if bdp < 2*MSS {
			bdp = 2 * MSS
		}
		target := bdp * 3
		if f.clampWnd == 0 || target < f.clampWnd {
			f.clampWnd = target
		}
		if f.clampWnd < dlMinWindow {
			f.clampWnd = dlMinWindow
		}
	}
}
