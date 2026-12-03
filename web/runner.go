package web

import (
	"encoding/json"
	"sync"

	"egressqm/sim"
)

// Runner drives one simulation in virtual time and broadcasts snapshots to
// connected browsers. Virtual time is advanced in fixed steps on demand so the
// dashboard can run at an adjustable wall-clock pace, pause and step.
type Runner struct {
	mu      sync.Mutex
	eng     *sim.Engine
	cfg     sim.Config
	step    sim.Time // virtual time advanced per tick
	paused  bool
	cond    *sync.Cond
	clients map[*client]struct{}
	latest  *sim.Snapshot
}

type client struct {
	send chan []byte
}

// NewRunner constructs a runner from a config.
func NewRunner(cfg sim.Config) (*Runner, error) {
	eng, err := sim.NewEngine(cfg)
	if err != nil {
		return nil, err
	}
	r := &Runner{
		eng:     eng,
		cfg:     cfg,
		step:    200 * sim.MS,
		clients: make(map[*client]struct{}),
	}
	r.cond = sync.NewCond(&r.mu)
	return r, nil
}

// Run loops until the configured duration, pausing when requested.
func (r *Runner) Run() {
	for {
		r.mu.Lock()
		for r.paused {
			r.cond.Wait()
		}
		eng := r.eng
		step := r.step
		r.mu.Unlock()

		target := eng.Now() + step
		if target > eng.Cfg.Duration {
			target = eng.Cfg.Duration
		}
		eng.Mu.Lock()
		eng.RunUntil(target)
		snap := eng.ForceSnapshot()
		eng.Mu.Unlock()
		if snap != nil {
			r.publish(snap)
		}
		if eng.Now() >= eng.Cfg.Duration {
			return
		}
	}
}

func (r *Runner) publish(snap *sim.Snapshot) {
	data, err := json.Marshal(snap)
	if err != nil {
		return
	}
	r.mu.Lock()
	r.latest = snap
	for c := range r.clients {
		select {
		case c.send <- data:
		default: // slow browser: drop this frame rather than block the sim
		}
	}
	r.mu.Unlock()
}

// Subscribe registers a client and returns the last snapshot if any.
func (r *Runner) Subscribe() (*client, []byte) {
	c := &client{send: make(chan []byte, 32)}
	r.mu.Lock()
	r.clients[c] = struct{}{}
	var first []byte
	if r.latest != nil {
		first, _ = json.Marshal(r.latest)
	}
	r.mu.Unlock()
	return c, first
}

func (r *Runner) unsubscribe(c *client) {
	r.mu.Lock()
	delete(r.clients, c)
	close(c.send)
	r.mu.Unlock()
}

// SetPaused toggles the run loop.
func (r *Runner) SetPaused(paused bool) {
	r.mu.Lock()
	r.paused = paused
	if !paused {
		r.cond.Broadcast()
	}
	r.mu.Unlock()
}

// SetMode switches the uplink discipline at the current virtual time and
// immediately publishes a fresh snapshot so the dashboard reflects the change.
func (r *Runner) SetMode(mode sim.SchedulerMode) {
	eng := r.Engine()
	eng.Mu.Lock()
	eng.SetMode(mode, eng.Now())
	snap := eng.ForceSnapshot()
	eng.Mu.Unlock()
	r.mu.Lock()
	r.latest = snap
	r.mu.Unlock()
	if snap != nil {
		r.publish(snap)
	}
}

// SetStep changes the virtual-time advance per wall-clock tick (speed control).
func (r *Runner) SetStep(step sim.Time) {
	r.mu.Lock()
	if step > 0 {
		r.step = step
	}
	r.mu.Unlock()
}

// Snapshot returns the most recent snapshot.
func (r *Runner) Snapshot() *sim.Snapshot {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.latest
}

// Engine returns the underlying engine.
func (r *Runner) Engine() *sim.Engine {
	return r.eng
}
