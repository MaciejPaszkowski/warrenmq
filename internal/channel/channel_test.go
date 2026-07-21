package channel

import (
	"io"
	"log/slog"
	"testing"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/storage"
)

type countingWriter struct{ deliveries int }

func (w *countingWriter) WriteFrame(*amqp.Frame) error { return nil }
func (w *countingWriter) WriteMethod(_ uint16, classID, methodID uint16, _ []byte) error {
	if classID == amqp.ClassBasic && methodID == amqp.MBasicDeliver {
		w.deliveries++
	}
	return nil
}
func (*countingWriter) FrameMax() uint32 { return 131072 }

type testWriter struct{}

func (testWriter) WriteFrame(*amqp.Frame) error                     { return nil }
func (testWriter) WriteMethod(uint16, uint16, uint16, []byte) error { return nil }
func (testWriter) FrameMax() uint32                                 { return 131072 }

func TestQoSPrefetchLimitsReservations(t *testing.T) {
	channel := New(1, testWriter{}, nil, nil)
	channel.SetQoS(1, false)
	if _, ok := channel.ReserveUnacked("c1", "q", 1, 1, 1); !ok {
		t.Fatal("first delivery should receive credit")
	}
	if _, ok := channel.ReserveUnacked("c1", "q", 2, 2, 1); ok {
		t.Fatal("second delivery must be blocked by prefetch")
	}
	if _, ok := channel.ReserveUnacked("c2", "q", 2, 2, 1); !ok {
		t.Fatal("per-consumer prefetch should allow another consumer")
	}
	channel.ReleaseUnacked(1)
	if _, ok := channel.ReserveUnacked("c1", "q", 3, 3, 1); !ok {
		t.Fatal("credit should be released")
	}
}

func TestManualAckSettlesPersistentDelivery(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	b := broker.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	channel := New(1, testWriter{}, b, nil)
	if err := b.AddConsumer(&broker.Consumer{Tag: "c1", Queue: "jobs", Channel: channel}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	if err := channel.Ack(1, false); err != nil {
		t.Fatal(err)
	}
	indexes, err := store.QueueIndex("jobs")
	if err != nil {
		t.Fatal(err)
	}
	if len(indexes) != 0 {
		t.Fatalf("expected settled queue, found %d indexes", len(indexes))
	}
}

func TestMultipleAckWithZeroTagSettlesAll(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	b := broker.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	channel := New(1, testWriter{}, b, nil)
	if err := b.AddConsumer(&broker.Consumer{Tag: "c1", Queue: "jobs", Channel: channel}); err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 3; i++ {
		if err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
			t.Fatal(err)
		}
	}
	b.Dispatch()
	if err := channel.Ack(0, true); err != nil {
		t.Fatal(err)
	}
	indexes, err := store.QueueIndex("jobs")
	if err != nil {
		t.Fatal(err)
	}
	if len(indexes) != 0 {
		t.Fatalf("expected all deliveries settled, found %d", len(indexes))
	}
}

func TestUnknownDeliveryTagReturnsError(t *testing.T) {
	channel := New(1, testWriter{}, nil, nil)
	if err := channel.Ack(42, false); err == nil {
		t.Fatal("expected unknown delivery tag error")
	}
}

func TestRecoverWithoutRequeueRedeliversToOriginalConsumer(t *testing.T) {
	store, err := storage.Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	b := broker.New(store, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if err := b.Recover(); err != nil {
		t.Fatal(err)
	}
	if _, err := b.DeclareQueue("jobs", false, true, false, false, nil); err != nil {
		t.Fatal(err)
	}
	writer := &countingWriter{}
	channel := New(1, writer, b, nil)
	if err := b.AddConsumer(&broker.Consumer{Tag: "c1", Queue: "jobs", Channel: channel}); err != nil {
		t.Fatal(err)
	}
	if err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
		t.Fatal(err)
	}
	b.Dispatch()
	if err := channel.Recover(false); err != nil {
		t.Fatal(err)
	}
	if writer.deliveries != 2 {
		t.Fatalf("deliveries = %d; want 2", writer.deliveries)
	}
	if err := channel.Ack(1, false); err != nil {
		t.Fatal(err)
	}
}

func TestPublisherSequenceStartsAtOne(t *testing.T) {
	channel := New(1, testWriter{}, nil, nil)
	if _, enabled := channel.BeginPublish(); enabled {
		t.Fatal("confirms unexpectedly enabled")
	}
	channel.EnableConfirm()
	for want := uint64(1); want <= 3; want++ {
		got, enabled := channel.BeginPublish()
		if !enabled || got != want {
			t.Fatalf("sequence = %d, enabled = %v; want %d, true", got, enabled, want)
		}
	}
}
