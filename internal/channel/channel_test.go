package channel

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"reflect"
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
func (w *countingWriter) WriteContent(_ uint16, classID, methodID uint16, _ []byte, _ *amqp.MessageProperties, _ []byte) error {
	if classID == amqp.ClassBasic && methodID == amqp.MBasicDeliver {
		w.deliveries++
	}
	return nil
}
func (*countingWriter) FrameMax() uint32 { return 131072 }

type testWriter struct{}

func (testWriter) WriteFrame(*amqp.Frame) error                     { return nil }
func (testWriter) WriteMethod(uint16, uint16, uint16, []byte) error { return nil }
func (testWriter) WriteContent(uint16, uint16, uint16, []byte, *amqp.MessageProperties, []byte) error {
	return nil
}
func (testWriter) FrameMax() uint32 { return 131072 }

type protocolEventWriter struct {
	events  []string
	ackTag  uint64
	nackTag uint64
}

func (w *protocolEventWriter) WriteFrame(*amqp.Frame) error { return nil }
func (w *protocolEventWriter) WriteMethod(_ uint16, classID, methodID uint16, args []byte) error {
	w.events = append(w.events, fmt.Sprintf("method:%d:%d", classID, methodID))
	if classID == amqp.ClassBasic && methodID == amqp.MBasicAck && len(args) >= 8 {
		w.ackTag = binary.BigEndian.Uint64(args[:8])
	}
	if classID == amqp.ClassBasic && methodID == amqp.MBasicNack && len(args) >= 8 {
		w.nackTag = binary.BigEndian.Uint64(args[:8])
	}
	return nil
}
func (w *protocolEventWriter) WriteContent(_ uint16, classID, methodID uint16, _ []byte, _ *amqp.MessageProperties, _ []byte) error {
	w.events = append(w.events, fmt.Sprintf("content:%d:%d", classID, methodID))
	return nil
}
func (*protocolEventWriter) FrameMax() uint32 { return 131072 }

type publishBroker struct {
	routes   int
	err      error
	confirms int
}

func (b *publishBroker) Publish(string, string, *amqp.MessageProperties, []byte) (int, error) {
	return b.routes, b.err
}
func (b *publishBroker) RecordConfirm(string, string, *amqp.MessageProperties) { b.confirms++ }
func (*publishBroker) Ack(string, uint64, uint64) error                        { return nil }
func (*publishBroker) Nack(string, uint64, uint64, uint32, bool) error         { return nil }
func (*publishBroker) Redeliver(string, string, uint64, uint64, uint64, uint32) error {
	return nil
}
func (*publishBroker) RemoveConsumer(string, string) {}

type settlementBroker struct {
	ackCalls  []uint64
	nackCalls []uint64
	failMsgID uint64
}

func (*settlementBroker) Publish(string, string, *amqp.MessageProperties, []byte) (int, error) {
	return 1, nil
}
func (*settlementBroker) RecordConfirm(string, string, *amqp.MessageProperties) {}
func (b *settlementBroker) Ack(_ string, _ uint64, msgID uint64) error {
	b.ackCalls = append(b.ackCalls, msgID)
	if msgID == b.failMsgID {
		return errors.New("injected ack failure")
	}
	return nil
}
func (b *settlementBroker) Nack(_ string, _ uint64, msgID uint64, _ uint32, _ bool) error {
	b.nackCalls = append(b.nackCalls, msgID)
	if msgID == b.failMsgID {
		return errors.New("injected nack failure")
	}
	return nil
}
func (*settlementBroker) Redeliver(string, string, uint64, uint64, uint64, uint32) error {
	return nil
}
func (*settlementBroker) RemoveConsumer(string, string) {}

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
	if _, err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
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
		if _, err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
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
	if _, err := b.Publish("", "jobs", &amqp.MessageProperties{DeliveryMode: amqp.DeliveryPersistent}, []byte("job")); err != nil {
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

func TestMandatoryReturnPrecedesPublisherConfirm(t *testing.T) {
	w := &protocolEventWriter{}
	b := &publishBroker{routes: 0}
	ch := New(1, w, b, nil)
	ch.SetState(ChannelStateOpen)
	ch.EnableConfirm()

	publish := &amqp.BasicPublish{Exchange: "events", RoutingKey: "missing", Mandatory: true}
	args := amqp.EncodeBasicPublish(0, publish.Exchange, publish.RoutingKey, true, false)
	if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: methodPayload(publish, args)}, b, 1024); err != nil {
		t.Fatal(err)
	}
	header := (&amqp.MessageProperties{ContentType: "text/plain"}).EncodeHeader(amqp.ClassBasic, 0)
	if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameHeader, Channel: 1, Payload: header}, b, 1024); err != nil {
		t.Fatal(err)
	}

	want := []string{
		fmt.Sprintf("content:%d:%d", amqp.ClassBasic, amqp.MBasicReturn),
		fmt.Sprintf("method:%d:%d", amqp.ClassBasic, amqp.MBasicAck),
	}
	if !reflect.DeepEqual(w.events, want) {
		t.Fatalf("events = %#v; want %#v", w.events, want)
	}
	if w.ackTag != 1 || b.confirms != 1 {
		t.Fatalf("ack tag = %d, confirms = %d; want 1, 1", w.ackTag, b.confirms)
	}
}

func TestPublisherSequenceIgnoresPublishesBeforeConfirmMode(t *testing.T) {
	w := &protocolEventWriter{}
	b := &publishBroker{routes: 1}
	ch := New(1, w, b, nil)
	ch.SetState(ChannelStateOpen)

	for _, confirm := range []bool{false, true} {
		if confirm {
			ch.EnableConfirm()
		}
		publish := &amqp.BasicPublish{Exchange: "events", RoutingKey: "key"}
		args := amqp.EncodeBasicPublish(0, publish.Exchange, publish.RoutingKey, false, false)
		if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: methodPayload(publish, args)}, b, 1024); err != nil {
			t.Fatal(err)
		}
		if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameHeader, Channel: 1, Payload: (&amqp.MessageProperties{}).EncodeHeader(amqp.ClassBasic, 0)}, b, 1024); err != nil {
			t.Fatal(err)
		}
	}
	if w.ackTag != 1 {
		t.Fatalf("first confirmed publish tag = %d; want 1", w.ackTag)
	}
}

func TestQueueFullProducesNegativePublisherConfirm(t *testing.T) {
	w := &protocolEventWriter{}
	b := &publishBroker{err: broker.ErrQueueFull}
	ch := New(1, w, b, nil)
	ch.SetState(ChannelStateOpen)
	ch.EnableConfirm()

	publish := &amqp.BasicPublish{Exchange: "events", RoutingKey: "tasks"}
	args := amqp.EncodeBasicPublish(0, publish.Exchange, publish.RoutingKey, false, false)
	if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: methodPayload(publish, args)}, b, 1024); err != nil {
		t.Fatal(err)
	}
	header := (&amqp.MessageProperties{}).EncodeHeader(amqp.ClassBasic, 0)
	if _, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameHeader, Channel: 1, Payload: header}, b, 1024); err != nil {
		t.Fatal(err)
	}
	if w.nackTag != 1 {
		t.Fatalf("negative confirm tag = %d; want 1", w.nackTag)
	}
	if ch.State() != ChannelStateOpen {
		t.Fatalf("channel state = %v; want open", ch.State())
	}
	if b.confirms != 0 {
		t.Fatalf("successful confirms = %d; want 0", b.confirms)
	}
}

func TestImmediatePublishFailsBeforeContentAssembly(t *testing.T) {
	b := &publishBroker{routes: 1}
	ch := New(1, testWriter{}, b, nil)
	ch.SetState(ChannelStateOpen)
	publish := &amqp.BasicPublish{Exchange: "events", RoutingKey: "key", Immediate: true}
	args := amqp.EncodeBasicPublish(0, publish.Exchange, publish.RoutingKey, false, true)
	_, err := ch.ProcessFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: methodPayload(publish, args)}, b, 1024)
	var protocolErr *ProtocolError
	if !errors.As(err, &protocolErr) || protocolErr.Code != amqp.ReplyNotImplemented {
		t.Fatalf("error = %v; want NOT_IMPLEMENTED protocol error", err)
	}
	if ch.assembler.State != AssemblerStateIdle {
		t.Fatalf("assembler state = %v; want idle", ch.assembler.State)
	}
}

func TestMultipleAckRetainsFailedAndSubsequentDeliveries(t *testing.T) {
	b := &settlementBroker{failMsgID: 2}
	ch := New(1, testWriter{}, b, nil)
	for msgID := uint64(1); msgID <= 3; msgID++ {
		ch.ReserveGetUnacked("queue", msgID, msgID, 1)
	}
	if err := ch.Ack(0, true); err == nil {
		t.Fatal("expected injected ACK failure")
	}
	if !reflect.DeepEqual(b.ackCalls, []uint64{1, 2}) {
		t.Fatalf("ACK order = %#v", b.ackCalls)
	}
	if _, ok := ch.unacked[1]; ok {
		t.Fatal("successfully acknowledged tag remained unacked")
	}
	if ch.unacked[2] == nil || ch.unacked[3] == nil {
		t.Fatalf("unacked after failure = %#v", ch.unacked)
	}
}

func TestMultipleNackRetainsFailedAndSubsequentDeliveries(t *testing.T) {
	b := &settlementBroker{failMsgID: 2}
	ch := New(1, testWriter{}, b, nil)
	for msgID := uint64(1); msgID <= 3; msgID++ {
		ch.ReserveGetUnacked("queue", msgID, msgID, 1)
	}
	if err := ch.Nack(0, true, true); err == nil {
		t.Fatal("expected injected NACK failure")
	}
	if !reflect.DeepEqual(b.nackCalls, []uint64{1, 2}) {
		t.Fatalf("NACK order = %#v", b.nackCalls)
	}
	if _, ok := ch.unacked[1]; ok {
		t.Fatal("successfully rejected tag remained unacked")
	}
	if ch.unacked[2] == nil || ch.unacked[3] == nil {
		t.Fatalf("unacked after failure = %#v", ch.unacked)
	}
}

func methodPayload(method amqp.Method, args []byte) []byte {
	payload := make([]byte, 4+len(args))
	binary.BigEndian.PutUint16(payload[0:2], method.ClassID())
	binary.BigEndian.PutUint16(payload[2:4], method.MethodID())
	copy(payload[4:], args)
	return payload
}
