package api

import (
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/storage"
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
	if err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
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
