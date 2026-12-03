package sim

// DefaultRates is the evening schedule: base rate, a prime-time cut to half,
// a deeper cut, then recovery.
func DefaultRates(duration Time) []RateStep {
	steps := []RateStep{
		{At: duration / 4, UpBPS: 0, DownBPS: 0}, // 0 means "cut to 50%", resolved below
		{At: duration / 2, UpBPS: 0, DownBPS: 0},
		{At: duration * 3 / 4, UpBPS: 0, DownBPS: 0},
	}
	return steps
}

// buildScenario creates households and their flows, schedules bandwidth
// changes and the periodic stats/control tick.
func buildScenario(e *Engine) {
	cfg := e.Cfg

	// resolve rate steps: half, then ~30%, then recovery
	for i := range cfg.Rates {
		switch i {
		case 0:
			cfg.Rates[i].UpBPS = cfg.UpBPS / 2
			cfg.Rates[i].DownBPS = cfg.DownBPS / 2
		case 1:
			cfg.Rates[i].UpBPS = cfg.UpBPS * 3 / 10
			cfg.Rates[i].DownBPS = cfg.DownBPS * 3 / 10
		case 2:
			cfg.Rates[i].UpBPS = cfg.UpBPS
			cfg.Rates[i].DownBPS = cfg.DownBPS
		}
		e.schedule(cfg.Rates[i].At, EvRate, -1, Up, int64(i))
	}

	// stats + control tick every 100ms
	tick := 100 * MS
	for t := tick; t < cfg.Duration; t += tick {
		e.schedule(t, EvTick, -1, Up, int64(t/tick))
	}

	// households
	var flowID int32
	addFlow := func(house int32, kind AppKind, trans Transport, dir Direction, start Time, ect bool) *Flow {
		f := newFlow(flowID, house, kind, trans, dir, start)
		f.ECT = ect
		e.flows = append(e.flows, f)
		e.byID[f.ID] = f
		flowID++
		return f
	}

	for h := int32(0); h < int32(cfg.Households); h++ {
		// every household browses the web (short TCP flows with think time)
		web := addFlow(h, AppWeb, TCPLike, Down, e.rng.Exp(50*MS), true)
		web.WebFlow = true
		web.ThinkMean = 3 * SEC
		web.PageMean = 120 * 1024
		web.AppRemain = 40 * 1024
		web.sparseBudget = 128 * 1024
		e.scheduleApp(web, web.Start)

		// activity mix via weighted pick
		role := e.rng.Pick([]int{45, 20, 20, 15}) // bulk / game / video / quiet
		switch role {
		case 0: // batch downloader — long-lived down bulk, some up bulk
			dl := addFlow(h, AppBulk, TCPLike, Down, e.rng.Exp(200*MS), h%20 != 0)
			dl.AppRemain = 64 * 1024 * 1024
			dl.sparseBudget = 32 * 1024
			e.scheduleApp(dl, dl.Start)
			if e.rng.Booln(0.35) {
				ul := addFlow(h, AppBulk, TCPLike, Up, e.rng.Exp(500*MS), h%20 != 0)
				ul.AppRemain = 16 * 1024 * 1024
				ul.sparseBudget = 32 * 1024
				e.scheduleApp(ul, ul.Start)
			}
		case 1: // online game: small UDP both directions, strict pacing
			gup := addFlow(h, AppGame, UDPLike, Up, e.rng.Exp(300*MS), true)
			gup.AppPktLen = 120
			gup.AppInterval = 50 * MS
			gup.AppJitter = 5 * MS
			gup.AppRemain = 1 << 30
			e.scheduleApp(gup, gup.Start)
			gdn := addFlow(h, AppGame, UDPLike, Down, gup.Start, true)
			gdn.AppPktLen = 160
			gdn.AppInterval = 50 * MS
			gdn.AppJitter = 5 * MS
			gdn.AppRemain = 1 << 30
			e.scheduleApp(gdn, gdn.Start)
		case 2: // video call / streaming: variable rate UDP-ish + some TCP
			v := addFlow(h, AppVideo, UDPLike, Down, e.rng.Exp(400*MS), true)
			v.AppPktLen = 900
			v.AppInterval = 33 * MS
			v.AppJitter = 4 * MS
			v.AppRemain = 1 << 30
			e.scheduleApp(v, v.Start)
			if e.rng.Booln(0.5) {
				vu := addFlow(h, AppVideo, UDPLike, Up, v.Start, true)
				vu.AppPktLen = 700
				vu.AppInterval = 33 * MS
				vu.AppJitter = 4 * MS
				vu.AppRemain = 1 << 30
				e.scheduleApp(vu, vu.Start)
			}
		}

		// batch download waves: synchronized big downloads at two peak times
		if h%7 == 0 {
			wave := addFlow(h, AppBulk, TCPLike, Down, cfg.Duration/3+e.rng.Exp(2*SEC), h%20 != 0)
			wave.AppRemain = 128 * 1024 * 1024
			wave.sparseBudget = 32 * 1024
			e.scheduleApp(wave, wave.Start)
		}
	}

	// a second wave later in the evening
	for h := int32(0); h < int32(cfg.Households); h += 11 {
		wave := addFlow(h, AppBulk, TCPLike, Down, cfg.Duration*2/3+e.rng.Exp(2*SEC), h%20 != 0)
		wave.AppRemain = 96 * 1024 * 1024
		wave.sparseBudget = 32 * 1024
		e.scheduleApp(wave, wave.Start)
	}
}
