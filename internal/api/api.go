// Package api exposes a JSON management API for the broker.
package api

import (
	"crypto/subtle"
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/readiness"
	"github.com/maciej/warrenmq/internal/storage"
	versionpkg "github.com/maciej/warrenmq/internal/version"
)

// Server exposes the management HTTP API.
type Server struct {
	b         *broker.Broker
	store     *storage.Store
	username  string
	password  string
	readiness *readiness.State
	*http.Server
}

// New creates the management server.
func New(addr string, b *broker.Broker, store *storage.Store, username, password string) *Server {
	return NewWithReadiness(addr, b, store, username, password, nil)
}

// NewWithReadiness creates the management server with runtime readiness tracking.
func NewWithReadiness(addr string, b *broker.Broker, store *storage.Store, username, password string, state *readiness.State) *Server {
	mux := http.NewServeMux()
	s := &Server{b: b, store: store, username: username, password: password, readiness: state}
	s.Server = &http.Server{
		Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 15 * time.Second, WriteTimeout: 30 * time.Second,
		IdleTimeout: 60 * time.Second, MaxHeaderBytes: 1 << 20,
	}
	mux.HandleFunc("/healthz", s.healthz)
	mux.HandleFunc("/readyz", s.readyz)
	mux.Handle("/api/overview", s.requireAuth(http.HandlerFunc(s.overview)))
	mux.Handle("/api/exchanges", s.requireAuth(http.HandlerFunc(s.listExchanges)))
	mux.Handle("/api/queues", s.requireAuth(http.HandlerFunc(s.listQueues)))
	mux.Handle("/api/queues/", s.requireAuth(http.HandlerFunc(s.queueOps)))
	mux.Handle("/api/bindings", s.requireAuth(http.HandlerFunc(s.listBindings)))
	mux.Handle("/metrics", s.requireAuth(http.HandlerFunc(s.metrics)))
	return s
}

func (s *Server) readyz(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		methodNotAllowed(w, http.MethodGet)
		return
	}
	if s.readiness != nil {
		snapshot := s.readiness.Snapshot()
		status := http.StatusOK
		statusText := "ready"
		if !snapshot.Ready() {
			status = http.StatusServiceUnavailable
			statusText = "not_ready"
		}
		writeJSON(w, status, map[string]interface{}{
			"status":         statusText,
			"schema_version": versionpkg.Schema,
			"checks":         snapshot,
		})
		return
	}
	version, err := s.store.Version()
	if err != nil {
		s.b.RecordStorageFailure()
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "error": "storage version unavailable"})
		return
	}
	info, err := os.Stat(s.store.Path())
	if err != nil || !info.IsDir() || version != versionpkg.Schema {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "not_ready", "schema_version": version})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ready", "schema_version": version})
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
		"version":        versionpkg.Product,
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
	counters, authFailures, storageFailures, startedAt := s.b.MetricsSnapshot()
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
	metricHelp(w, "warrenmq_process_start_time_seconds", "Process start time as Unix seconds.", "gauge")
	fmt.Fprintf(w, "warrenmq_process_start_time_seconds %d\n", startedAt.Unix())
	metricHelp(w, "warrenmq_storage_size_bytes", "BadgerDB storage size in bytes.", "gauge")
	fmt.Fprintf(w, "warrenmq_storage_size_bytes %d\n", s.store.Size())
	freeBytes, freeRatio := filesystemFree(s.store.Path())
	metricHelp(w, "warrenmq_storage_free_bytes", "Free bytes on the storage filesystem.", "gauge")
	fmt.Fprintf(w, "warrenmq_storage_free_bytes %d\n", freeBytes)
	metricHelp(w, "warrenmq_storage_free_ratio", "Fraction of storage filesystem space available.", "gauge")
	fmt.Fprintf(w, "warrenmq_storage_free_ratio %g\n", freeRatio)
	metricHelp(w, "warrenmq_auth_failures_total", "Rejected AMQP or management authentication attempts.", "counter")
	fmt.Fprintf(w, "warrenmq_auth_failures_total %d\n", authFailures)
	metricHelp(w, "warrenmq_storage_failures_total", "Broker storage operation failures.", "counter")
	fmt.Fprintf(w, "warrenmq_storage_failures_total %d\n", storageFailures)

	queueGauges := []struct {
		name, help string
		value      func(broker.QueueInfo) interface{}
	}{
		{"warrenmq_queue_ready", "Ready messages in a queue.", func(q broker.QueueInfo) interface{} { return q.Ready }},
		{"warrenmq_queue_inflight", "In-flight messages in a queue.", func(q broker.QueueInfo) interface{} { return q.InFlight }},
		{"warrenmq_queue_consumers", "Active consumers on a queue.", func(q broker.QueueInfo) interface{} { return q.Consumers }},
		{"warrenmq_queue_oldest_message_age_seconds", "Age of the oldest ready message in seconds.", func(q broker.QueueInfo) interface{} { return q.OldestMessageAgeSeconds }},
		{"warrenmq_queue_oldest_inflight_age_seconds", "Age of the oldest in-flight delivery in seconds.", func(q broker.QueueInfo) interface{} { return q.OldestInFlightAgeSeconds }},
		{"warrenmq_queue_max_length", "Configured ready-message capacity; zero means unlimited.", func(q broker.QueueInfo) interface{} { return q.MaxLength }},
	}
	for _, gauge := range queueGauges {
		metricHelp(w, gauge.name, gauge.help, "gauge")
		for _, q := range qs {
			fmt.Fprintf(w, "%s{queue=%s} %v\n", gauge.name, strconv.Quote(q.Name), gauge.value(q))
		}
	}
	queueCounters := []struct {
		name, help string
		value      func(broker.QueueMetrics) uint64
	}{
		{"warrenmq_queue_published_total", "Messages published to a queue.", func(m broker.QueueMetrics) uint64 { return m.Published }},
		{"warrenmq_queue_confirmed_total", "Publisher-confirmed messages routed to a queue.", func(m broker.QueueMetrics) uint64 { return m.Confirmed }},
		{"warrenmq_queue_delivered_total", "Message deliveries from a queue.", func(m broker.QueueMetrics) uint64 { return m.Delivered }},
		{"warrenmq_queue_acked_total", "Acknowledged messages in a queue.", func(m broker.QueueMetrics) uint64 { return m.Acked }},
		{"warrenmq_queue_rejected_total", "Rejected messages in a queue.", func(m broker.QueueMetrics) uint64 { return m.Rejected }},
		{"warrenmq_queue_requeued_total", "Requeued messages in a queue.", func(m broker.QueueMetrics) uint64 { return m.Requeued }},
		{"warrenmq_queue_redelivered_total", "Redeliveries from a queue.", func(m broker.QueueMetrics) uint64 { return m.Redelivered }},
		{"warrenmq_queue_dead_lettered_total", "Messages dead-lettered from a queue.", func(m broker.QueueMetrics) uint64 { return m.DeadLettered }},
		{"warrenmq_queue_dead_letter_failures_total", "Failed dead-letter operations for a queue.", func(m broker.QueueMetrics) uint64 { return m.DeadLetterFailures }},
	}
	for _, counter := range queueCounters {
		metricHelp(w, counter.name, counter.help, "counter")
		for _, q := range qs {
			fmt.Fprintf(w, "%s{queue=%s} %d\n", counter.name, strconv.Quote(q.Name), counter.value(counters[q.Name]))
		}
	}
}

func metricHelp(w http.ResponseWriter, name, help, metricType string) {
	fmt.Fprintf(w, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, metricType)
}

func filesystemFree(path string) (uint64, float64) {
	var stats syscall.Statfs_t
	if err := syscall.Statfs(path, &stats); err != nil {
		return 0, 0
	}
	free := uint64(stats.Bavail) * uint64(stats.Bsize)
	total := uint64(stats.Blocks) * uint64(stats.Bsize)
	if total == 0 {
		return free, 0
	}
	return free, float64(free) / float64(total)
}

func (s *Server) requireAuth(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, password, ok := r.BasicAuth()
		validUsername := subtle.ConstantTimeCompare([]byte(username), []byte(s.username)) == 1
		validPassword := subtle.ConstantTimeCompare([]byte(password), []byte(s.password)) == 1
		if !ok || !validUsername || !validPassword {
			s.b.RecordAuthFailure()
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
