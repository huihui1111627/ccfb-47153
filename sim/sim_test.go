package sim

import "testing"

func TestCellRounding(t *testing.T) {
	cases := []struct {
		raw, cells, wire int
	}{
		{40, 1, 256},   // small ACK: header+40=56 fits one cell, padded to 256
		{240, 1, 256},  // 240+16=256 exactly
		{241, 2, 512},  // 257 bytes -> two cells
		{1448, 6, 1536},
	}
	for _, c := range cases {
		if got := CellCount(c.raw); got != c.cells {
			t.Errorf("CellCount(%d)=%d want %d", c.raw, got, c.cells)
		}
		if got := WireLen(c.raw); got != c.wire {
			t.Errorf("WireLen(%d)=%d want %d", c.raw, got, c.wire)
		}
		if WireTime(c.raw, 1_000_000_000) <= NaiveTime(c.raw, 1_000_000_000) {
			t.Errorf("cell-rounded time must exceed naive time for %d", c.raw)
		}
	}
}

func TestDeterministic(t *testing.T) {
	cfg := func(seed int64) Config {
		return Config{
			Seed: seed, Duration: 5 * SEC, Households: 20, FlowTableSize: 16,
			UpBPS: 100 * 1024 * 1024 / 8, DownBPS: 400 * 1024 * 1024 / 8,
			Rates: DefaultRates(5 * SEC), Mode: ModeSmart,
		}
	}
	e1, _ := NewEngine(cfg(42))
	e1.RunToEnd()
	e2, _ := NewEngine(cfg(42))
	e2.RunToEnd()
	if e1.stats.UpWireBytes != e2.stats.UpWireBytes ||
		e1.stats.DnWireBytes != e2.stats.DnWireBytes ||
		e1.stats.Drops != e2.stats.Drops ||
		e1.stats.Marks != e2.stats.Marks {
		t.Fatal("same seed produced different results")
	}
	e3, _ := NewEngine(cfg(43))
	e3.RunToEnd()
	if e3.stats.UpWireBytes == e1.stats.UpWireBytes && e3.stats.DnWireBytes == e1.stats.DnWireBytes {
		t.Fatal("different seeds produced identical results")
	}
}

// newIsolatedEngine builds a SMART engine with no scenario flows so tests can
// attach their own flows without ID collisions.
func newIsolatedEngine() *Engine {
	cfg := Config{
		Seed: 1, Duration: SEC, Households: 4, FlowTableSize: 8,
		UpBPS: 100 * 1024 * 1024 / 8, DownBPS: 400 * 1024 * 1024 / 8,
		Mode: ModeSmart,
	}
	cfg.defaults()
	e := &Engine{
		Cfg:    cfg,
		rng:    NewPCG32(1),
		byID:   make(map[int32]*Flow),
		histQ:  NewHistogram(),
		histDL: NewHistogram(),
		stats:  NewStats(cfg.Households),
	}
	e.upLink = NewLink(Up, cfg.UpBPS, cfg.PropDelay)
	e.downLink = NewLink(Down, cfg.DownBPS, cfg.PropDelay)
	e.upLink.eng = e
	e.downLink.eng = e
	e.opQ = newFIFOQueue(8*1024*1024, 20000)
	e.sched = newSmartScheduler(e)
	e.dlCtrl = newDownController(e)
	return e
}

func addTestFlow(e *Engine, kind AppKind, trans Transport, dir Direction) *Flow {
	id := int32(len(e.flows))
	f := newFlow(id, 0, kind, trans, dir, 0)
	f.ECT = true
	e.flows = append(e.flows, f)
	e.byID[id] = f
	return f
}

func TestACKFiltering(t *testing.T) {
	e := newIsolatedEngine()
	s := e.sched.(*smartScheduler)
	f := addTestFlow(e, AppBulk, TCPLike, Up)
	s.assignSlot(f)

	mkACK := func(ack int64, flags uint32) *Packet {
		p := NewPacket()
		p.FlowID = f.ID
		p.Dir = Up
		p.Len = ACKPktLen
		p.Ack = ack
		p.Flags = FlagACK | FlagPureACK | flags
		p.EnqTime = e.now
		return p
	}
	// pin the uplink busy so enqueued packets are retained, not transmitted
	e.upLink.idle = false
	e.upLink.busyUntil = 100 * SEC

	// the second ACK covers the first (newer cumulative ack supersedes it)
	s.enqueue(e, mkACK(1000, 0), e.now)
	s.enqueue(e, mkACK(2000, 0), e.now)
	if f.qPkts != 1 || f.qHead.Ack != 2000 {
		t.Fatalf("newer ACK should supersede older, qPkts=%d", f.qPkts)
	}
	// a third, even newer ACK: it survives as the freshest clock
	s.enqueue(e, mkACK(3000, 0), e.now)
	if f.qPkts != 1 {
		t.Fatalf("expected 1 surviving ACK, got %d", f.qPkts)
	}
	if f.qHead.Ack != 3000 {
		t.Fatalf("surviving ACK must be the newest, got %d", f.qHead.Ack)
	}
	// an ECE ACK must never be filtered
	s.enqueue(e, mkACK(4000, FlagECE), e.now)
	if f.qPkts != 2 {
		t.Fatalf("ECE ACK must be retained, qPkts=%d", f.qPkts)
	}
	// a timestamp-option ACK must never be filtered
	s.enqueue(e, mkACK(5000, FlagTS), e.now)
	if f.qPkts != 3 {
		t.Fatalf("TS ACK must be retained, qPkts=%d", f.qPkts)
	}
}

func TestSparseDemotion(t *testing.T) {
	e := newIsolatedEngine()
	s := e.sched.(*smartScheduler)
	f := addTestFlow(e, AppBulk, TCPLike, Up)
	s.assignSlot(f)
	if f.band != 0 {
		t.Fatal("new flow should start in sparse band")
	}
	e.upLink.idle = false
	e.upLink.busyUntil = 100 * SEC
	// bulk flows have a small finite sparse budget; exhausting it demotes them
	for i := 0; i < 200 && f.band == 0; i++ {
		p := NewPacket()
		p.FlowID = f.ID
		p.Dir = Up
		p.Len = MSS
		p.Flags = FlagACK
		e.now = Time(i+1) * MS
		s.enqueue(e, p, e.now)
	}
	if f.band != 1 {
		t.Fatal("sustained bulk flow must be demoted to regular band")
	}
}

func TestHistogramPercentile(t *testing.T) {
	h := NewHistogram()
	for i := 0; i < 100; i++ {
		h.Add(Time(i+1) * MS)
	}
	if h.Percentile(0.5) <= 0 || h.Percentile(0.99) < h.Percentile(0.5) {
		t.Fatal("percentile ordering wrong")
	}
	if h.Count != 100 {
		t.Fatalf("count=%d want 100", h.Count)
	}
}

func TestFIFOModeNoFiltering(t *testing.T) {
	e, _ := NewEngine(Config{
		Seed: 1, Duration: SEC, Households: 4, FlowTableSize: 8,
		UpBPS: 100 * 1024 * 1024 / 8, DownBPS: 400 * 1024 * 1024 / 8,
		Mode: ModeFIFO,
	})
	if _, ok := e.sched.(*fifoScheduler); !ok {
		t.Fatal("expected FIFO scheduler")
	}
	if e.Cfg.EnableACKFilter || e.Cfg.WebControl {
		t.Fatal("FIFO mode must disable ACK filtering and local downlink control")
	}
}

func TestModeSwitch(t *testing.T) {
	e, _ := NewEngine(Config{
		Seed: 1, Duration: 10 * SEC, Households: 10, FlowTableSize: 8,
		UpBPS: 100 * 1024 * 1024 / 8, DownBPS: 400 * 1024 * 1024 / 8,
		Rates: DefaultRates(10 * SEC), Mode: ModeSmart,
	})
	e.RunUntil(2 * SEC)
	e.SetMode(ModeFIFO, e.now)
	if e.sched.Mode() != ModeFIFO {
		t.Fatal("switch to FIFO failed")
	}
	e.RunUntil(4 * SEC)
	e.SetMode(ModeSmart, e.now)
	if e.sched.Mode() != ModeSmart {
		t.Fatal("switch back to SMART failed")
	}
	e.RunUntil(6 * SEC)
}
