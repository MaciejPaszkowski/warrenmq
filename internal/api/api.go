// Package api exposes a JSON management API for the broker.
package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"

	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/storage"
)

// Server exposes the management HTTP API.
type Server struct {
	b     *broker.Broker
	store *storage.Store
	*http.Server
}

// New creates the management server.
func New(addr string, b *broker.Broker, store *storage.Store) *Server {
	mux := http.NewServeMux()
	s := &Server{b: b, store: store, Server: &http.Server{Addr: addr, Handler: mux}}
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/api/overview", s.overview)
	mux.HandleFunc("/api/exchanges", s.listExchanges)
	mux.HandleFunc("/api/queues", s.listQueues)
	mux.HandleFunc("/api/queues/", s.queueOps)
	mux.HandleFunc("/api/bindings", s.listBindings)
	mux.HandleFunc("/metrics", s.metrics)
	return s
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	qs := s.b.ListQueues()
	ready := 0
	for _, q := range qs {
		ready += q.Ready
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"product":       "warrenmq",
		"version":       "0.1.0",
		"queue_count":   len(qs),
		"ready_messages": ready,
	})
}

func (s *Server) listExchanges(w http.ResponseWriter, r *http.Request) {
	exs := s.b.ListExchanges()
	writeJSON(w, http.StatusOK, exs)
}

func (s *Server) listQueues(w http.ResponseWriter, r *http.Request) {
	qs := s.b.ListQueues()
	writeJSON(w, http.StatusOK, qs)
}

func (s *Server) listBindings(w http.ResponseWriter, r *http.Request) {
	bd, err := s.store.AllBindings()
	if err != nil {
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, bd)
}

// queueOps handles /api/queues/{name} and /api/queues/{name}/purge
func (s *Server) queueOps(w http.ResponseWriter, r *http.Request) {
	path := r.URL.Path[len("/api/queues/"):]
	if path == "" {
		s.listQueues(w, r)
		return
	}
	switch {
	case strings.HasSuffix(path, "/purge"):
		name := path[:len(path)-len("/purge")]
		count, err := s.b.PurgeQueue(name)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]uint32{"purged": count})
	case r.Method == http.MethodDelete:
		count, err := s.b.DeleteQueue(path, false, false)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]uint32{"deleted": count})
	default:
		writeJSON(w, http.StatusNotFound, map[string]string{"error": "not found"})
	}
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	qs := s.b.ListQueues()
	w.Header().Set("Content-Type", "text/plain")
	ready := 0
	consumers := 0
	for _, q := range qs {
		ready += q.Ready
		consumers += q.Consumers
	}
	fmt.Fprintf(w, "# HELP warrenmq_queues_total Number of queues.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_queues_total gauge\n")
	fmt.Fprintf(w, "warrenmq_queues_total %d\n", len(qs))
	fmt.Fprintf(w, "# HELP warrenmq_ready_messages_total Ready messages across queues.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_ready_messages_total gauge\n")
	fmt.Fprintf(w, "warrenmq_ready_messages_total %d\n", ready)
	fmt.Fprintf(w, "# HELP warrenmq_consumers_total Active consumers.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_consumers_total gauge\n")
	fmt.Fprintf(w, "warrenmq_consumers_total %d\n", consumers)
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
