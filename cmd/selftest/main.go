package main

import (
	"flag"
	"fmt"
	"os"

	"egressqm/sim"
)

func main() {
	seed := flag.Int64("seed", 20261204, "fixed RNG seed")
	houses := flag.Int("houses", 400, "households")
	durationS := flag.Int("duration", 120, "simulated seconds")
	table := flag.Int("table", 256, "flow table capacity")
	out := flag.String("out", "selftest_report.md", "markdown report path")
	flag.Parse()

	duration := sim.Time(*durationS) * sim.SEC
	upBPS := int64(300 * 1024 * 1024 / 8) // 300 Mbit/s uplink provision
	downBPS := int64(1000 * 1024 * 1024 / 8)

	run := func(mode sim.SchedulerMode, label string) *sim.Engine {
		cfg := sim.Config{
			Seed: *seed, Duration: duration, Households: *houses,
			FlowTableSize: *table, UpBPS: upBPS, DownBPS: downBPS,
			Rates: sim.DefaultRates(duration), Mode: mode,
		}
		eng, err := sim.NewEngine(cfg)
		if err != nil {
			fmt.Fprintf(os.Stderr, "%s: %v\n", label, err)
			os.Exit(1)
		}
		eng.RunToEnd()
		return eng
	}

	smart := run(sim.ModeSmart, "SMART")
	fifo := run(sim.ModeFIFO, "FIFO")

	rep := sim.BuildReport(smart, fifo)
	text := rep.Markdown()
	if err := os.WriteFile(*out, []byte(text), 0644); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fmt.Println(text)
	fmt.Printf("\nreport written to %s\n", *out)
}
