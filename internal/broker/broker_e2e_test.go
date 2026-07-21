package broker

import (
	"bytes"
	"context"
	"io"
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
	mu      sync.Mutex
	tag     int
	deliver []fakeDeliver
	nextTag uint64
}

type fakeDeliver struct {
	tag         string
	delivery    uint64
	redelivered bool
	exchange    string
	routingKey  string
	props       *amqp.MessageProperties
	body        []byte
}

func (f *fakeChannel) Deliver(tag string, delivery uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deliver = append(f.deliver, fakeDeliver{tag, delivery, redelivered, exchange, routingKey, props, body})
	return nil
}
func (f *fakeChannel) AckConfirm(uint64)     {}
func (f *fakeChannel) NackConfirm(uint64)    {}
func (f *fakeChannel) CanAccept(string) bool { return true }
func (f *fakeChannel) ReserveUnacked(_, _ string, _, _ uint64, _ uint8) (uint64, bool) {
	f.nextTag++
	return f.nextTag, true
}
func (f *fakeChannel) ReleaseUnacked(uint64) {}

func newTestBroker(t *testing.T) (*Broker, *storage.Store) {
	t.Helper()
	dir := filepath.Join(os.TempDir(), "warrenmq-test-"+t.Name())
	_ = os.RemoveAll(dir)
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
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

func TestPersistentFanoutPayloadSurvivesFirstQueueSettlement(t *testing.T) {
	b, _ := newTestBroker(t)
	if err := b.DeclareExchange("events", amqp.ExchangeFanout, false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"q1", "q2"} {
		if _, err := b.DeclareQueue(name, false, true, false, false, nil); err != nil {
			t.Fatal(err)
		}
		if err := b.BindQueue(name, "events", "", nil); err != nil {
			t.Fatal(err)
		}
	}
	body := []byte("shared payload")
	props := &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}
	if err := b.Publish("events", "", props, body); err != nil {
		t.Fatal(err)
	}
	first := &fakeChannel{}
	if err := b.AddConsumer(&Consumer{Tag: "c1", Queue: "q1", Channel: first, NoAck: true}); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	second := &fakeChannel{}
	if err := b.AddConsumer(&Consumer{Tag: "c2", Queue: "q2", Channel: second, NoAck: true}); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	if len(first.deliver) != 1 || len(second.deliver) != 1 {
		t.Fatalf("expected one delivery per queue, got %d and %d", len(first.deliver), len(second.deliver))
	}
	if !bytes.Equal(second.deliver[0].body, body) {
		t.Fatalf("second queue payload mismatch: %q", second.deliver[0].body)
	}
}

func TestNackRequeueRedeliversWithoutRestart(t *testing.T) {
	b, store := newTestBroker(t)
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	props := &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}
	if err := b.Publish("", "jobs", props, []byte("job")); err != nil {
		t.Fatal(err)
	}
	consumer := &fakeChannel{}
	if err := b.AddConsumer(&Consumer{Tag: "c1", Queue: "jobs", Channel: consumer}); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	index, err := store.QueueIndex("jobs")
	if err != nil || len(index) != 1 {
		t.Fatalf("queue index: %v, %v", index, err)
	}
	if err := b.Nack("jobs", index[0].Seq, index[0].MsgID, 1, true); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	if len(consumer.deliver) != 2 {
		t.Fatalf("expected redelivery, got %d deliveries", len(consumer.deliver))
	}
	if !consumer.deliver[1].redelivered {
		t.Fatal("expected redelivered flag")
	}
}

func TestRestartRedeliversInflightMessage(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	log := slog.New(slog.NewTextHandler(io.Discard, nil))
	b := New(store, log)
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
		t.Fatal(err)
	}
	first := &fakeChannel{}
	if err := b.AddConsumer(&Consumer{Tag: "c1", Queue: "jobs", Channel: first}); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = storage.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	recovered := New(store, log)
	if err := recovered.Recover(); err != nil {
		t.Fatal(err)
	}
	second := &fakeChannel{}
	if err := recovered.AddConsumer(&Consumer{Tag: "c2", Queue: "jobs", Channel: second, NoAck: true}); err != nil {
		t.Fatal(err)
	}
	recovered.Dispatch()
	if len(second.deliver) != 1 || !second.deliver[0].redelivered {
		t.Fatalf("expected one redelivery after restart, got %#v", second.deliver)
	}
}
