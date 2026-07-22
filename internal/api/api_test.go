package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/readiness"
	"github.com/maciej/warrenmq/internal/storage"
	versionpkg "github.com/maciej/warrenmq/internal/version"
)

func newTestAPI(t *testing.T) (*Server, *broker.Broker) {
	t.Helper()
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = store.Close() })
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	b := broker.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	return New("127.0.0.1:0", b, store, "admin", "secret"), b
}

func TestReadinessChecksStorageSchema(t *testing.T) {
	server, _ := newTestAPI(t)
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	res := httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", res.Code, res.Body.String())
	}
	if !strings.Contains(res.Body.String(), `"schema_version":"`+versionpkg.Schema+`"`) {
		t.Fatalf("body = %s", res.Body.String())
	}
}

func TestRuntimeReadinessReportsStartupAndShutdownState(t *testing.T) {
	server, b := newTestAPI(t)
	state := readiness.New()
	server = NewWithReadiness("127.0.0.1:0", b, server.store, "admin", "secret", state)
	req := httptest.NewRequest(http.MethodGet, "/readyz", nil)
	res := httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("startup status = %d; want 503", res.Code)
	}
	state.MarkSchema(true)
	state.MarkRecovery(true)
	state.MarkStorage(nil)
	state.MarkListener(true)
	res = httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("ready status = %d, body = %s", res.Code, res.Body.String())
	}
	state.MarkShutdown()
	res = httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusServiceUnavailable {
		t.Fatalf("shutdown status = %d; want 503", res.Code)
	}
}

func TestMetricsExposeQueueAndOperationalSeries(t *testing.T) {
	server, b := newTestAPI(t)
	args := amqp.Table{"x-max-length": int32(10000), "x-overflow": "reject-publish"}
	if _, err := b.DeclareQueue("tasks", false, true, false, false, args); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("", "tasks", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	req.SetBasicAuth("admin", "secret")
	res := httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("status = %d", res.Code)
	}
	for _, expected := range []string{
		`warrenmq_queue_ready{queue="tasks"} 1`,
		`warrenmq_queue_published_total{queue="tasks"} 1`,
		`warrenmq_queue_max_length{queue="tasks"} 10000`,
		`warrenmq_queue_oldest_inflight_age_seconds{queue="tasks"} 0`,
		"warrenmq_process_start_time_seconds",
		"warrenmq_storage_free_ratio",
		"warrenmq_auth_failures_total",
	} {
		if !strings.Contains(res.Body.String(), expected) {
			t.Errorf("metrics missing %q", expected)
		}
	}
}

func TestManagementRequiresAuthentication(t *testing.T) {
	server, _ := newTestAPI(t)
	req := httptest.NewRequest(http.MethodGet, "/api/overview", nil)
	res := httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d; want 401", res.Code)
	}

	req = httptest.NewRequest(http.MethodGet, "/api/overview", nil)
	req.SetBasicAuth("admin", "secret")
	res = httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusOK {
		t.Fatalf("authenticated status = %d; want 200", res.Code)
	}
}

func TestGetCannotPurgeQueue(t *testing.T) {
	server, b := newTestAPI(t)
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
		t.Fatal(err)
	}
	req := httptest.NewRequest(http.MethodGet, "/api/queues/jobs/purge", nil)
	req.SetBasicAuth("admin", "secret")
	res := httptest.NewRecorder()
	server.Handler.ServeHTTP(res, req)
	if res.Code != http.StatusMethodNotAllowed {
		t.Fatalf("status = %d; want 405", res.Code)
	}
	ready, _, err := b.QueueStats("jobs")
	if err != nil || ready != 1 {
		t.Fatalf("ready = %d, err = %v; queue was mutated", ready, err)
	}
}
