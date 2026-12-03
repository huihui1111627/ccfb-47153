package main

import (
	"flag"
	"log"

	"egressqm/sim"
	"egressqm/web"
)

func main() {
	addr := flag.String("addr", ":8080", "HTTP listen address")
	seed := flag.Int64("seed", 20261204, "fixed RNG seed")
	houses := flag.Int("houses", 400, "households")
	durationS := flag.Int("duration", 120, "simulated seconds")
	table := flag.Int("table", 256, "flow table capacity")
	upMbit := flag.Float64("up-mbit", 300, "provisioned uplink Mbit/s")
	dnMbit := flag.Float64("down-mbit", 1000, "provisioned downlink Mbit/s")
	flag.Parse()

	duration := sim.Time(*durationS) * sim.SEC
	cfg := sim.Config{
		Seed: *seed,
		Duration: duration,
		Households: *houses,
		FlowTableSize: *table,
		UpBPS: int64(*upMbit * 1024 * 1024 / 8),
		DownBPS: int64(*dnMbit * 1024 * 1024 / 8),
		Rates: sim.DefaultRates(duration),
		Mode: sim.ModeSmart,
	}
	runner, err := web.NewRunner(cfg)
	if err != nil {
		log.Fatal(err)
	}
	go runner.Run()
	srv := web.NewServer(runner)
	log.Fatal(srv.ListenAndServe(*addr))
}
