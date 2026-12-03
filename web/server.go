package web

import (
	"embed"
	"encoding/json"
	"log"
	"net/http"

	"github.com/gorilla/websocket"

	"egressqm/sim"
)

//go:embed static/*
var staticFS embed.FS

// Server exposes the simulation over HTTP: a dashboard page, a WebSocket
// snapshot stream and control endpoints.
type Server struct {
	runner   *Runner
	upgrader websocket.Upgrader
}

func NewServer(runner *Runner) *Server {
	return &Server{
		runner: runner,
		upgrader: websocket.Upgrader{
			CheckOrigin: func(r *http.Request) bool { return true },
		},
	}
}

// Routes registers all handlers on the given mux.
func (s *Server) Routes(mux *http.ServeMux) {
	mux.Handle("/", http.FileServer(http.FS(staticFS)))
	mux.HandleFunc("/ws", s.handleWS)
	mux.HandleFunc("/api/mode", s.handleMode)
	mux.HandleFunc("/api/pause", s.handlePause)
	mux.HandleFunc("/api/speed", s.handleSpeed)
	mux.HandleFunc("/api/snapshot", s.handleSnapshot)
}

func (s *Server) handleWS(w http.ResponseWriter, r *http.Request) {
	conn, err := s.upgrader.Upgrade(w, r, nil)
	if err != nil {
		return
	}
	defer conn.Close()

	c, first := s.runner.Subscribe()
	defer s.runner.unsubscribe(c)
	if first != nil {
		if err := conn.WriteMessage(websocket.TextMessage, first); err != nil {
			return
		}
	}
	// writer goroutine: pump snapshot frames to the socket
	done := make(chan struct{})
	go func() {
		defer close(done)
		for data := range c.send {
			if err := conn.WriteMessage(websocket.TextMessage, data); err != nil {
				return
			}
		}
	}()
	// reader: consume control frames; a disconnect closes the connection
	for {
		if _, _, err := conn.ReadMessage(); err != nil {
			return
		}
	}
}

type modeRequest struct {
	Mode string `json:"mode"`
}

func (s *Server) handleMode(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "post only", http.StatusMethodNotAllowed)
		return
	}
	var req modeRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	switch req.Mode {
	case "SMART":
		s.runner.SetMode(sim.ModeSmart)
	case "FIFO":
		s.runner.SetMode(sim.ModeFIFO)
	default:
		http.Error(w, "unknown mode", http.StatusBadRequest)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

type pauseRequest struct {
	Paused bool `json:"paused"`
}

func (s *Server) handlePause(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "post only", http.StatusMethodNotAllowed)
		return
	}
	var req pauseRequest
	json.NewDecoder(r.Body).Decode(&req)
	s.runner.SetPaused(req.Paused)
	w.WriteHeader(http.StatusNoContent)
}

type speedRequest struct {
	StepMS int64 `json:"step_ms"`
}

func (s *Server) handleSpeed(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "post only", http.StatusMethodNotAllowed)
		return
	}
	var req speedRequest
	json.NewDecoder(r.Body).Decode(&req)
	if req.StepMS > 0 {
		s.runner.SetStep(sim.Time(req.StepMS) * sim.MS)
	}
	w.WriteHeader(http.StatusNoContent)
}

func (s *Server) handleSnapshot(w http.ResponseWriter, r *http.Request) {
	snap := s.runner.Snapshot()
	if snap == nil {
		w.WriteHeader(http.StatusServiceUnavailable)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(snap)
}

// ListenAndServe starts the dashboard.
func (s *Server) ListenAndServe(addr string) error {
	mux := http.NewServeMux()
	s.Routes(mux)
	log.Printf("dashboard listening on http://%s", addr)
	return http.ListenAndServe(addr, mux)
}
