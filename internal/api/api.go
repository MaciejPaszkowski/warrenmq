// Package api exposes a JSON management API for the broker.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/storage"
)

// Server exposes the management HTTP API.
type Server struct {
	b        *broker.Broker
	store    *storage.Store
	username string
	password string
	*http.Server
}

// New creates the management server.
func New(addr string, b *broker.Broker, store *storage.Store, username, password string) *Server {
	mux := http.NewServeMux()
	s := &Server{b: b, store: store, username: username, password: password}
	s.Server = &http.Server{
		Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 1 << 20,
	}
	mux.HandleFunc("/healthz", s.healthz)
	mux.Handle("/api/overview", s.requireAuth(http.HandlerFunc(s.overview)))
	mux.Handle("/api/exchanges", s.requireAuth(http.HandlerFunc(s.listExchanges)))
	mux.Handle("/api/queues", s.requireAuth(http.HandlerFunc(s.listQueues)))
	mux.Handle("/api/queues/", s.requireAuth(http.HandlerFunc(s.queueOps)))
	mux.Handle("/api/bindings", s.requireAuth(http.HandlerFunc(s.listBindings)))
	mux.Handle("/metrics", s.requireAuth(http.HandlerFunc(s.metrics)))
	return s
}

func (s *Server) healthz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"ok"}`))
}

func (s *Server) overview(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	qs := s.b.ListQueues()
	ready := 0
	for _, q := range qs {
		ready += q.Ready
	}
	writeJSON(w, http.StatusOK, map[string]interface{}{
		"product":        "warrenmq",
		"version":        "0.2.0",
		"queue_count":    len(qs),
		"ready_messages": ready,
	})
}

func (s *Server) listExchanges(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	exs := s.b.ListExchanges()
	writeJSON(w, http.StatusOK, exs)
}

func (s *Server) listQueues(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	qs := s.b.ListQueues()
	writeJSON(w, http.StatusOK, qs)
}

func (s *Server) listBindings(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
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
		if r.Method != http.MethodPost {
			methodNotAllowed(w, http.MethodPost)
			return
		}
		name := path[:len(path)-len("/purge")]
		if name == "" || strings.Contains(name, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid queue name"})
			return
		}
		count, err := s.b.PurgeQueue(name)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]uint32{"purged": count})
	case r.Method == http.MethodDelete:
		if strings.Contains(path, "/") {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid queue name"})
			return
		}
		count, err := s.b.DeleteQueue(path, false, false)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, map[string]uint32{"deleted": count})
	default:
		methodNotAllowed(w, http.MethodDelete)
	}
}

func (s *Server) metrics(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	qs := s.b.ListQueues()
	w.Header().Set("Content-Type", "text/plain")
	ready := 0
	inFlight := 0
	consumers := 0
	for _, q := range qs {
		ready += q.Ready
		inFlight += q.InFlight
		consumers += q.Consumers
	}
	fmt.Fprintf(w, "# HELP warrenmq_queues_total Number of queues.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_queues_total gauge\n")
	fmt.Fprintf(w, "warrenmq_queues_total %d\n", len(qs))
	fmt.Fprintf(w, "# HELP warrenmq_ready_messages_total Ready messages across queues.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_ready_messages_total gauge\n")
	fmt.Fprintf(w, "warrenmq_ready_messages_total %d\n", ready)
	fmt.Fprintf(w, "# HELP warrenmq_inflight_messages_total In-flight messages awaiting acknowledgement.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_inflight_messages_total gauge\n")
	fmt.Fprintf(w, "warrenmq_inflight_messages_total %d\n", inFlight)
	fmt.Fprintf(w, "# HELP warrenmq_consumers_total Active consumers.\n")
	fmt.Fprintf(w, "# TYPE warrenmq_consumers_total gauge\n")
	fmt.Fprintf(w, "warrenmq_consumers_total %d\n", consumers)
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		validUsername := subtle.ConstantTimeCompare([]byte(username), []byte(s.username)) == 1
		validPassword := subtle.ConstantTimeCompare([]byte(password), []byte(s.password)) == 1
		if !ok || !validUsername || !validPassword {
			w.Header().Set("WWW-Authenticate", `Basic realm="warrenmq"`)
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "unauthorized"})
			return
		}
		next.ServeHTTP(w, r)
	})
}

func methodNotAllowed(w http.ResponseWriter, methods ...string) {
	w.Header().Set("Allow", strings.Join(methods, ", "))
	writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "method not allowed"})
}

func writeJSON(w http.ResponseWriter, code int, v interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}
