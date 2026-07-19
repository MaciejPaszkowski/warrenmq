package broker

import (
	"bytes"
	"context"
	"log/slog"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/storage"
)

// fakeChannel captures deliveries instead of writing to a socket.
type fakeChannel struct {
	mu     sync.Mutex
	tag    int
	deliver []fakeDeliver
	nextTag uint64
}

type fakeDeliver struct {
	tag        string
	delivery   uint64
	redelivered bool
	exchange    string
	routingKey  string
	props      *amqp.MessageProperties
	body       []byte
}

func (f *fakeChannel) Deliver(tag string, delivery uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliver = append(f.deliver, fakeDeliver{tag, delivery, redelivered, exchange, routingKey, props, body})
	return nil
}
func (f *fakeChannel) NextDeliveryTag() uint64 { f.nextTag++; return f.nextTag }
func (f *fakeChannel) AckConfirm(uint64)     {}

func newTestBroker(t *testing.T) (*Broker, *storage.Store) {
	t.Helper()
	dir := filepath.Join(os.TempDir(), "warrenmq-test-"+t.Name())
	_ = os.RemoveAll(dir)
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	b := New(store, slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: slog.LevelError})))
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	return b, store
}

func TestDeclareAndPersist(t *testing.T) {
	b, _ := newTestBroker(t)
	if _, err := b.DeclareQueue("q1", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.BindQueue("q1", "", "q1", nil); err != nil {
		t.Fatal(err)
	}
	ready, cons, err := b.QueueStats("q1")
	if err != nil {
		t.Fatal(err)
	}
	if ready != 0 || cons != 0 {
		t.Errorf("expected 0/0, got %d/%d", ready, cons)
	}
}

func TestPublishDirectAndConsume(t *testing.T) {
	b, _ := newTestBroker(t)
	_, err := b.DeclareQueue("celery", false, true, false, false, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.BindQueue("celery", "", "celery", nil); err != nil {
		t.Fatal(err)
	}

	props := &amqp.MessageProperties{
		ContentType:  "application/json",
		DeliveryMode: amqp.DeliveryPersistent,
		Priority:     5,
		Headers:      amqp.Table{"task": "add"},
	}
	body := []byte(`{"x":1,"y":2}`)
	if err := b.Publish("", "celery", props, body); err != nil {
		t.Fatal(err)
	}

	// dispatch
	b.Notify()
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-b.Notify():
				b.Dispatch()
			}
		}
	}()
	b.Dispatch()

	fc := &fakeChannel{}
	con := &Consumer{Tag: "c1", Queue: "celery", Channel: fc, NoAck: true}
	if err := b.AddConsumer(con); err != nil {
		t.Fatal(err)
	}
	// give dispatch loop a moment
	time.Sleep(50 * time.Millisecond)
	b.Dispatch()
	time.Sleep(50 * time.Millisecond)

	fc.mu.Lock()
	defer fc.mu.Unlock()
	if len(fc.deliver) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(fc.deliver))
	}
	d := fc.deliver[0]
	if d.routingKey != "celery" {
		t.Errorf("routingKey mismatch: %q", d.routingKey)
	}
	if !bytes.Equal(d.body, body) {
		t.Errorf("body mismatch: %q", d.body)
	}
	if d.props.ContentType != "application/json" {
		t.Errorf("content-type mismatch: %q", d.props.ContentType)
	}
}
