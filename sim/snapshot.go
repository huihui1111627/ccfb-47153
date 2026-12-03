package sim

// Snapshot is the JSON payload streamed to the browser.
type Snapshot struct {
	Tick        int    `json:"tick"`
	TimeNS      int64  `json:"time_ns"`
	Mode        string `json:"mode"`
	UpBPS       int64  `json:"up_bps"`
	DownBPS     int64  `json:"down_bps"`

	// interval rates (bit/s measured over the last 100ms)
	UpUtil       float64 `json:"up_util"`
	DownUtil     float64 `json:"down_util"`
	UpIntervalBPS  int64 `json:"up_interval_bps"`
	DownIntervalBPS int64 `json:"down_interval_bps"`

	// line occupancy estimation gap (requirement #1)
	WireTimeNS  int64 `json:"wire_time_ns"`
	NaiveTimeNS int64 `json:"naive_time_ns"`
	EstGapPct   float64 `json:"est_gap_pct"`
	WireBytes   int64 `json:"wire_bytes"`
	NaiveBytes  int64 `json:"naive_bytes"`

	// queues
	QBytes   int `json:"q_bytes"`
	QPkts    int `json:"q_pkts"`
	OpQBytes int `json:"op_q_bytes"`
	OpQPkts  int `json:"op_q_pkts"`

	// counters
	Drops  int64 `json:"drops"`
	Marks  int64 `json:"marks"`
	EnqDrops int64 `json:"enq_drops"`
	CodelDrops int64 `json:"codel_drops"`
	OpDrops int64 `json:"op_drops"`

	// ACK filtering (requirement #2)
	AckFiltered     int64 `json:"ack_filtered"`
	AckFilteredWire int64 `json:"ack_filtered_wire"`

	// flow table pressure (requirement #5)
	OverflowNow   int64 `json:"overflow_now"`
	OverflowMax   int64 `json:"overflow_max"`
	OverflowBytes int64 `json:"overflow_bytes"`
	FlowTableSize int   `json:"flow_table_size"`
	ActiveFlows   int   `json:"active_flows"`

	// downlink local control (requirement #7)
	DLCutEvents int64 `json:"dl_cut_events"`
	DLCostBytes int64 `json:"dl_cost_bytes"`
	DLQDelayNS  int64 `json:"dl_qdelay_ns"`
	DLControlOn bool  `json:"dl_control_on"`

	// rate adaptation (requirement #6)
	RateEvents int `json:"rate_events"`
	MaxQAfterCutNS int64 `json:"max_q_after_cut_ns"`

	// aggregate delay distribution
	QHist  HistSnapshot `json:"q_hist"`
	DLHist HistSnapshot `json:"dl_hist"`

	// fairness among households over the last interval
	Jain float64 `json:"jain"`
	MaxMinRatio float64 `json:"max_min_ratio"`

	// household throughput (bit/s) — full list, houses are a few hundred
	Houses []HouseSnap `json:"houses"`
	// flow details, published at a slower cadence (nil most ticks)
	Flows []FlowSnap `json:"flows,omitempty"`
}

type HouseSnap struct {
	ID    int32   `json:"id"`
	BPS   int64   `json:"bps"`
	UpBPS int64   `json:"up_bps"`
	DnBPS int64   `json:"dn_bps"`
	Total int64   `json:"total"`
}

type FlowSnap struct {
	ID      int32  `json:"id"`
	House   int32  `json:"house"`
	Kind    string `json:"kind"`
	Dir     string `json:"dir"`
	Trans   string `json:"trans"`
	RxBytes int64  `json:"rx_bytes"`
	TxBytes int64  `json:"tx_bytes"`
	WireBPS int64  `json:"wire_bps"`
	QBytes  int    `json:"q_bytes"`
	Drops   int64  `json:"drops"`
	Marks   int64  `json:"marks"`
	AckFilt int64  `json:"ack_filt"`
	P50NS   int64  `json:"p50_ns"`
	P90NS   int64  `json:"p90_ns"`
	P99NS   int64  `json:"p99_ns"`
	Cwnd    int64  `json:"cwnd"`
	Band    int    `json:"band"`
	Overflow bool  `json:"overflow"`
}

// buildSnapshot assembles the JSON-facing state at time now.
func (e *Engine) buildSnapshot(now Time) *Snapshot {
	st := e.stats
	period := int64(TickInterval)
	upBPS := st.intervalUp * 8 * int64(SEC) / period
	dnBPS := st.intervalDown * 8 * int64(SEC) / period

	s := &Snapshot{
		Tick:       int(now / TickInterval),
		TimeNS:     int64(now),
		Mode:       e.sched.Mode().String(),
		UpBPS:      e.upLink.bps,
		DownBPS:    e.downLink.bps,
		UpIntervalBPS: upBPS,
		DownIntervalBPS: dnBPS,
		UpUtil:     float64(upBPS) / float64(e.upLink.bps),
		DownUtil:   float64(dnBPS) / float64(e.downLink.bps),
		WireTimeNS: int64(st.UpWireTime),
		NaiveTimeNS: int64(st.UpNaiveTime),
		WireBytes:  st.UpWireBytes,
		NaiveBytes: st.UpNaiveBytes,
		QBytes:     e.sched.pendingBytes(),
		QPkts:      e.sched.pendingPkts(),
		OpQBytes:   e.opQ.bytes,
		OpQPkts:    e.opQ.pkts,
		Drops:      st.Drops,
		Marks:      st.Marks,
		EnqDrops:   st.EnqDrops,
		CodelDrops: st.CodelDrops,
		OpDrops:    st.OperatorDrops,
		AckFiltered: st.AckFiltered,
		AckFilteredWire: st.AckFilteredWire,
		OverflowNow: st.OverflowNow,
		OverflowMax: st.OverflowMax,
		OverflowBytes: st.OverflowBytes,
		FlowTableSize: e.Cfg.FlowTableSize,
		DLCutEvents: st.DLCutEvents,
		DLCostBytes: st.DLCostBytes,
		DLQDelayNS: int64(st.DLLastQDelay),
		DLControlOn: e.dlCtrl != nil,
		RateEvents: st.RateEvents,
		MaxQAfterCutNS: int64(st.MaxQAfterCut),
		QHist:      e.histQ.Snapshot(),
		DLHist:     e.histDL.Snapshot(),
	}
	if st.UpNaiveTime > 0 {
		s.EstGapPct = float64(st.UpWireTime-st.UpNaiveTime) * 100 / float64(st.UpNaiveTime)
	}

	// households
	active := 0
	houses := make([]HouseSnap, st.Houses)
	var jainSum, jainSq float64
	var maxV int64
	minV := int64(1<<62)
	for i := 0; i < st.Houses; i++ {
		b := st.intervalHouse[i]
		bps := b * 8 * int64(SEC) / period
		houses[i] = HouseSnap{
			ID:    int32(i),
			BPS:   bps,
			UpBPS: st.intervalHouseUp[i] * 8 * int64(SEC) / period,
			DnBPS: st.intervalHouseDown[i] * 8 * int64(SEC) / period,
			Total: st.HouseBytes[i],
		}
		if b > 0 {
			active++
			jainSum += float64(b)
			jainSq += float64(b) * float64(b)
			if b > maxV {
				maxV = b
			}
			if b < minV {
				minV = b
			}
		}
	}
	if active > 0 && jainSq > 0 {
		s.Jain = jainSum * jainSum / (float64(active) * jainSq)
	}
	if minV > 0 {
		s.MaxMinRatio = float64(maxV) / float64(minV)
	}
	s.Houses = houses
	s.ActiveFlows = active

	// flow details every 5th tick
	if s.Tick%5 == 0 {
		s.Flows = e.flowSnapshots()
	}
	return s
}

func (e *Engine) flowSnapshots() []FlowSnap {
	out := make([]FlowSnap, 0, len(e.flows))
	period := int64(5 * TickInterval)
	for _, f := range e.flows {
		if f == nil || !f.Alive {
			continue
		}
		if f.Stats.PacketsTx == 0 && f.Stats.PacketsRx == 0 {
			continue
		}
		fn := FlowSnap{
			ID:      f.ID,
			House:   f.House,
			Kind:    f.Kind.String(),
			Dir:     dirString(f.Dir),
			Trans:   transString(f.Trans),
			RxBytes: f.Stats.RxDataBytes,
			TxBytes: f.Stats.TxDataBytes,
			WireBPS: f.Stats.WireBytes * 8 * int64(SEC) / max64(int64(e.now), 1),
			QBytes:  f.qBytes,
			Drops:   f.Stats.Dropped,
			Marks:   f.Stats.Marked,
			AckFilt: f.Stats.AckFiltered,
			Cwnd:    f.cwnd,
			Band:    f.band,
			Overflow: f.slot < 0,
		}
		if f.Stats.QDelayHist != nil {
			fn.P50NS = int64(f.Stats.QDelayHist.Percentile(0.5))
			fn.P90NS = int64(f.Stats.QDelayHist.Percentile(0.9))
			fn.P99NS = int64(f.Stats.QDelayHist.Percentile(0.99))
		}
		_ = period
		out = append(out, fn)
	}
	return out
}

func dirString(d Direction) string {
	if d == Up {
		return "up"
	}
	return "down"
}

func transString(t Transport) string {
	if t == UDPLike {
		return "udp"
	}
	return "tcp"
}

func max64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}
