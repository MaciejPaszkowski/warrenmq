// Package readiness tracks whether all broker startup and runtime dependencies
// are available to serve AMQP traffic safely.
package readiness

import "sync"

// Snapshot is an immutable view of the readiness state.
type Snapshot struct {
	Schema       bool   `json:"schema"`
	Recovery     bool   `json:"recovery"`
	Listener     bool   `json:"listener"`
	Storage      bool   `json:"storage"`
	ShuttingDown bool   `json:"shutting_down"`
	Error        string `json:"error,omitempty"`
}

// Ready reports whether every required component is healthy.
func (s Snapshot) Ready() bool {
	return s.Schema && s.Recovery && s.Listener && s.Storage && !s.ShuttingDown
}

// State is safe for concurrent use by startup, server, and health probe goroutines.
type State struct {
	mu       sync.RWMutex
	snapshot Snapshot
}

// New creates a not-ready state.
func New() *State { return &State{} }

// MarkSchema records completion of schema validation and migration.
func (s *State) MarkSchema(ready bool) {
	s.mu.Lock()
	s.snapshot.Schema = ready
	s.mu.Unlock()
}

// MarkRecovery records completion of in-memory topology recovery.
func (s *State) MarkRecovery(ready bool) {
	s.mu.Lock()
	s.snapshot.Recovery = ready
	s.mu.Unlock()
}

// MarkListener records whether the AMQP listener is accepting connections.
func (s *State) MarkListener(ready bool) {
	s.mu.Lock()
	s.snapshot.Listener = ready
	s.mu.Unlock()
}

// MarkStorage records the result of the latest storage read/write probe.
func (s *State) MarkStorage(err error) {
	s.mu.Lock()
	s.snapshot.Storage = err == nil
	if err == nil {
		s.snapshot.Error = ""
	} else {
		s.snapshot.Error = err.Error()
	}
	s.mu.Unlock()
}

// MarkShutdown prevents readiness from becoming true during graceful shutdown.
func (s *State) MarkShutdown() {
	s.mu.Lock()
	s.snapshot.ShuttingDown = true
	s.snapshot.Listener = false
	s.mu.Unlock()
}

// Snapshot returns a consistent copy of the current state.
func (s *State) Snapshot() Snapshot {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.snapshot
}
