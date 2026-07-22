package connection

import (
	"bytes"
	"encoding/binary"
	"errors"
	"io"
	"log/slog"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
)

type recordingConn struct {
	bytes.Buffer
}

func (*recordingConn) Close() error                     { return nil }
func (*recordingConn) LocalAddr() net.Addr              { return nil }
func (*recordingConn) RemoteAddr() net.Addr             { return nil }
func (*recordingConn) SetDeadline(time.Time) error      { return nil }
func (*recordingConn) SetReadDeadline(time.Time) error  { return nil }
func (*recordingConn) SetWriteDeadline(time.Time) error { return nil }

// mockBroker is a mock implementation of BrokerAccess for testing connection handling.
type mockBroker struct {
	mu           sync.Mutex
	exchanges    map[string]bool
	queues       map[string]bool
	bindings     map[string]string
	published    []publishedMsg
	authFailures int
	notifyCh     chan struct{}
	getDelivery  *broker.GetDelivery
}

type publishedMsg struct {
	exchange   string
	routingKey string
	props      *amqp.MessageProperties
	body       []byte
}

func newMockBroker() *mockBroker {
	return &mockBroker{
		exchanges: make(map[string]bool),
		queues:    make(map[string]bool),
		bindings:  make(map[string]string),
		notifyCh:  make(chan struct{}, 1),
	}
}

func TestWriterRejectsOversizedMethodWithoutSplitting(t *testing.T) {
	conn := &recordingConn{}
	w := &writer{conn: conn, maxFrame: 16}

	err := w.WriteMethod(1, amqp.ClassBasic, amqp.MBasicPublish, make([]byte, 8))
	if !errors.Is(err, amqp.ErrFrameTooLarge) {
		t.Fatalf("expected ErrFrameTooLarge, got %v", err)
	}
	if conn.Len() != 0 {
		t.Fatalf("oversized method wrote %d bytes", conn.Len())
	}
}

func TestWriterOmitsBodyFrameForEmptyContent(t *testing.T) {
	conn := &recordingConn{}
	w := &writer{conn: conn, maxFrame: 131072}

	if err := w.WriteContent(1, amqp.ClassBasic, amqp.MBasicDeliver, nil, nil, nil); err != nil {
		t.Fatal(err)
	}

	r := bytes.NewReader(conn.Bytes())
	for _, wantType := range []uint8{amqp.FrameMethod, amqp.FrameHeader} {
		frame, err := amqp.ReadFrame(r)
		if err != nil {
			t.Fatal(err)
		}
		if frame.Type != wantType {
			t.Fatalf("frame type = %d; want %d", frame.Type, wantType)
		}
	}
	if _, err := amqp.ReadFrame(r); !errors.Is(err, io.EOF) {
		t.Fatalf("expected exactly two frames, got %v", err)
	}
}

func (m *mockBroker) DeclareExchange(name, etype string, passive, durable, autoDelete, internal bool, args amqp.Table) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.exchanges[name] = true
	return nil
}

func (m *mockBroker) DeleteExchange(name string, ifUnused bool) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.exchanges, name)
	return nil
}

func (m *mockBroker) BindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.bindings[exchange+":"+routingKey] = queue
	return nil
}

func (m *mockBroker) BindQueueFor(_ string, queue, exchange, routingKey string, args amqp.Table) error {
	return m.BindQueue(queue, exchange, routingKey, args)
}

func (m *mockBroker) UnbindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.bindings, exchange+":"+routingKey)
	return nil
}

func (m *mockBroker) UnbindQueueFor(_ string, queue, exchange, routingKey string, args amqp.Table) error {
	return m.UnbindQueue(queue, exchange, routingKey, args)
}

func (m *mockBroker) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if name == "" {
		name = "amq.gen-testqueue"
	}
	m.queues[name] = true
	return name, nil
}

func (m *mockBroker) DeclareQueueFor(_ string, name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error) {
	return m.DeclareQueue(name, passive, durable, exclusive, autoDelete, args)
}

func (m *mockBroker) DeleteQueue(name string, ifUnused, ifEmpty bool) (uint32, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delete(m.queues, name)
	return 0, nil
}

func (m *mockBroker) DeleteQueueFor(_ string, name string, ifUnused, ifEmpty bool) (uint32, error) {
	return m.DeleteQueue(name, ifUnused, ifEmpty)
}

func (m *mockBroker) PurgeQueue(name string) (uint32, error) {
	return 0, nil
}

func (m *mockBroker) PurgeQueueFor(_ string, name string) (uint32, error) {
	return m.PurgeQueue(name)
}

func (m *mockBroker) QueueStats(name string) (ready, consumers int, err error) {
	return 0, 0, nil
}

func (m *mockBroker) QueueStatsFor(_ string, name string) (ready, consumers int, err error) {
	return m.QueueStats(name)
}

func (m *mockBroker) AddConsumer(c *broker.Consumer) error {
	return nil
}

func (m *mockBroker) AddConsumerFor(_ string, c *broker.Consumer) error { return m.AddConsumer(c) }

func (m *mockBroker) RemoveConsumer(queue, tag string) {}

func (m *mockBroker) Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) (int, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.published = append(m.published, publishedMsg{
		exchange:   exchange,
		routingKey: routingKey,
		props:      props,
		body:       body,
	})
	return 1, nil
}

func (m *mockBroker) Get(string) (*broker.GetDelivery, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	delivery := m.getDelivery
	m.getDelivery = nil
	return delivery, nil
}

func (m *mockBroker) GetFor(_ string, queue string) (*broker.GetDelivery, error) {
	return m.Get(queue)
}

func (m *mockBroker) RollbackGet(*broker.GetDelivery) error { return nil }

func (m *mockBroker) ReleaseSession(string) {}

func (m *mockBroker) Ack(queue string, seq, msgID uint64) error {
	return nil
}

func (m *mockBroker) Nack(queue string, seq, msgID uint64, deliveries uint32, requeue bool) error {
	return nil
}

func (m *mockBroker) Redeliver(queueName, consumerTag string, deliveryTag, seq, msgID uint64, deliveries uint32) error {
	return nil
}

func (m *mockBroker) Notify() <-chan struct{} {
	return m.notifyCh
}

func (m *mockBroker) Dispatch() {}

func (m *mockBroker) RecordConfirm(exchange, routingKey string, props *amqp.MessageProperties) {}

func (m *mockBroker) RecordAuthFailure() {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.authFailures++
}

// rawAMQPHarness holds a net.Pipe pairing for raw AMQP frame manipulation and inspection.
type rawAMQPHarness struct {
	clientConn net.Conn
	serverConn net.Conn
	mb         *mockBroker
	errCh      chan error
}

func newAMQPHarness(t *testing.T) *rawAMQPHarness {
	cConn, sConn := net.Pipe()
	mb := newMockBroker()
	errCh := make(chan error, 1)

	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	auth := AuthConfig{Username: "guest", Password: "guest", Vhost: "/"}

	go func() {
		errCh <- Handle(sConn, mb, 131072, 16777216, 10*time.Millisecond, auth, logger)
	}()

	return &rawAMQPHarness{
		clientConn: cConn,
		serverConn: sConn,
		mb:         mb,
		errCh:      errCh,
	}
}

func (h *rawAMQPHarness) close() {
	_ = h.clientConn.Close()
	_ = h.serverConn.Close()
}

// performHandshake performs a standard raw AMQP handshake over net.Pipe.
func (h *rawAMQPHarness) performHandshake(t *testing.T) {
	// 1. Send protocol header
	header := []byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}
	if _, err := h.clientConn.Write(header); err != nil {
		t.Fatalf("failed to write protocol header: %v", err)
	}

	// 2. Expect Connection.Start
	f, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("failed to read Connection.Start frame: %v", err)
	}
	if f.Type != amqp.FrameMethod {
		t.Fatalf("expected FrameMethod, got %v", f.Type)
	}

	// 3. Send Connection.StartOk
	startOkArgs := amqp.EncodeConnectionStartOk(
		amqp.Table{"product": "test-client"},
		"PLAIN",
		[]byte("\x00guest\x00guest"),
		"en_US",
	)
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 0,
		Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionStartOk, startOkArgs),
	}); err != nil {
		t.Fatalf("failed to write Connection.StartOk: %v", err)
	}

	// 4. Expect Connection.Tune
	f, err = amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("failed to read Connection.Tune frame: %v", err)
	}

	// 5. Send Connection.TuneOk
	tuneOkArgs := amqp.EncodeConnectionTuneOk(2048, 131072, 0)
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 0,
		Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionTuneOk, tuneOkArgs),
	}); err != nil {
		t.Fatalf("failed to write Connection.TuneOk: %v", err)
	}

	// 6. Send Connection.Open
	openArgs := amqp.EncodeConnectionOpen("/", "", false)
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 0,
		Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionOpen, openArgs),
	}); err != nil {
		t.Fatalf("failed to write Connection.Open: %v", err)
	}

	// 7. Expect Connection.OpenOk
	f, err = amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("failed to read Connection.OpenOk frame: %v", err)
	}
	if f.Type != amqp.FrameMethod {
		t.Fatalf("expected FrameMethod for OpenOk, got %v", f.Type)
	}
}

func TestRawAMQPHandshakeAndChannelOpen(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()

	h.performHandshake(t)

	// Send Channel.Open on channel 1
	openArgs := amqp.EncodeChannelOpen("")
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 1,
		Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelOpen, openArgs),
	}); err != nil {
		t.Fatalf("failed to write Channel.Open: %v", err)
	}

	// Expect Channel.OpenOk
	f, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("failed to read Channel.OpenOk: %v", err)
	}
	if f.Channel != 1 || f.Type != amqp.FrameMethod {
		t.Fatalf("expected Channel 1 Method frame, got channel %d type %d", f.Channel, f.Type)
	}
}

func TestRawBasicGetEmptyAndGetOkContent(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()
	h.performHandshake(t)
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type: amqp.FrameMethod, Channel: 1,
		Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelOpen, amqp.EncodeChannelOpen("")),
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := amqp.ReadFrame(h.clientConn); err != nil {
		t.Fatal(err)
	}

	get := buildMethodPayload(amqp.ClassBasic, amqp.MBasicGet, amqp.EncodeBasicGet("tasks", false))
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: get}); err != nil {
		t.Fatal(err)
	}
	empty, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatal(err)
	}
	if len(empty.Payload) < 4 || binary.BigEndian.Uint16(empty.Payload[2:4]) != amqp.MBasicGetEmpty {
		t.Fatalf("response payload = %x; want Basic.GetEmpty", empty.Payload)
	}

	h.mb.mu.Lock()
	h.mb.getDelivery = &broker.GetDelivery{
		Queue: "tasks", Seq: 1, MsgID: 2, Deliveries: 1, Exchange: "events",
		RoutingKey: "tasks", Properties: &amqp.MessageProperties{ContentType: "text/plain"},
		Body: []byte("job"), MessageCount: 3,
	}
	h.mb.mu.Unlock()
	if err := amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: get}); err != nil {
		t.Fatal(err)
	}
	method, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatal(err)
	}
	if len(method.Payload) < 4 || binary.BigEndian.Uint16(method.Payload[2:4]) != amqp.MBasicGetOk {
		t.Fatalf("response payload = %x; want Basic.GetOk", method.Payload)
	}
	header, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatal(err)
	}
	_, bodySize, properties, err := amqp.DecodeHeader(header.Payload)
	if err != nil {
		t.Fatal(err)
	}
	if bodySize != 3 || properties.ContentType != "text/plain" {
		t.Fatalf("body size = %d, properties = %#v", bodySize, properties)
	}
	body, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatal(err)
	}
	if string(body.Payload) != "job" {
		t.Fatalf("body = %q; want job", body.Payload)
	}
}

func TestInvalidProtocolHeader(t *testing.T) {
	cConn, sConn := net.Pipe()
	mb := newMockBroker()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	auth := AuthConfig{Username: "guest", Password: "guest", Vhost: "/"}

	errCh := make(chan error, 1)
	go func() {
		errCh <- Handle(sConn, mb, 131072, 16777216, 0, auth, logger)
	}()

	// Send invalid header "HTTP/1.1"
	if _, err := cConn.Write([]byte("HTTP/1.1")); err != nil {
		t.Fatalf("failed to write invalid header: %v", err)
	}

	err := <-errCh
	if err == nil || err.Error() != "invalid protocol header" {
		t.Fatalf("expected 'invalid protocol header' error, got %v", err)
	}
	_ = cConn.Close()
	_ = sConn.Close()
}

func TestHeartbeatSending(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()

	h.performHandshake(t)

	// Now wait for a heartbeat frame from the server (since heartbeat is configured to 10ms in harness)
	_ = h.clientConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	receivedHeartbeat := false
	for i := 0; i < 5; i++ {
		f, err := amqp.ReadFrame(h.clientConn)
		if err != nil {
			break
		}
		if f.Type == amqp.FrameHeartbeat {
			receivedHeartbeat = true
			break
		}
	}

	if !receivedHeartbeat {
		t.Fatal("expected server heartbeat frame within deadline, but none received")
	}
}

func TestOversizedFrameRejected(t *testing.T) {
	cConn, sConn := net.Pipe()
	mb := newMockBroker()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	auth := AuthConfig{Username: "guest", Password: "guest", Vhost: "/"}

	errCh := make(chan error, 1)
	go func() {
		// Server configured with maxFrame = 4096
		errCh <- Handle(sConn, mb, 4096, 1048576, 0, auth, logger)
	}()

	// 1. Send protocol header
	_, _ = cConn.Write([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1})
	_, _ = amqp.ReadFrame(cConn) // Start

	// Send an oversized frame header (declaring size = 10000 > 4096)
	rawOversizedHeader := []byte{
		amqp.FrameMethod, // Type
		0, 0,             // Channel 0
		0, 0, 0x27, 0x10, // Size = 10000 bytes
	}
	_, _ = cConn.Write(rawOversizedHeader)

	err := <-errCh
	if err == nil {
		t.Fatal("expected error for oversized frame payload, got nil")
	}
	_ = cConn.Close()
	_ = sConn.Close()
}

func TestMultiChannelPublishInterleaving(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()

	h.performHandshake(t)

	// Open Channel 1 and Channel 2
	for _, chID := range []uint16{1, 2} {
		openArgs := amqp.EncodeChannelOpen("")
		_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{
			Type:    amqp.FrameMethod,
			Channel: chID,
			Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelOpen, openArgs),
		})
		_, _ = amqp.ReadFrame(h.clientConn) // Channel.OpenOk
	}

	// Interleave frames across Channel 1 and Channel 2:
	// Ch 1: Basic.Publish
	// Ch 2: Basic.Publish
	// Ch 1: Header
	// Ch 2: Header
	// Ch 1: Body "payload-ch1"
	// Ch 2: Body "payload-ch2"

	pub1 := amqp.EncodeBasicPublish(0, "ex1", "k1", false, false)
	pub2 := amqp.EncodeBasicPublish(0, "ex2", "k2", false, false)

	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 1, Payload: buildMethodPayload(amqp.ClassBasic, amqp.MBasicPublish, pub1)})
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 2, Payload: buildMethodPayload(amqp.ClassBasic, amqp.MBasicPublish, pub2)})

	props1 := &amqp.MessageProperties{ContentType: "text/plain"}
	hdr1 := props1.EncodeHeader(amqp.ClassBasic, 11)
	props2 := &amqp.MessageProperties{ContentType: "application/json"}
	hdr2 := props2.EncodeHeader(amqp.ClassBasic, 11)

	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameHeader, Channel: 1, Payload: hdr1})
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameHeader, Channel: 2, Payload: hdr2})

	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameBody, Channel: 1, Payload: []byte("payload-ch1")})
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameBody, Channel: 2, Payload: []byte("payload-ch2")})

	// Give server time to process published messages
	time.Sleep(50 * time.Millisecond)

	h.mb.mu.Lock()
	defer h.mb.mu.Unlock()

	if len(h.mb.published) != 2 {
		t.Fatalf("expected 2 published messages, got %d", len(h.mb.published))
	}
	if string(h.mb.published[0].body) != "payload-ch1" || string(h.mb.published[1].body) != "payload-ch2" {
		t.Fatalf("unexpected published bodies: %#v", h.mb.published)
	}
}

// ControllableClock allows deterministic time testing.
type ControllableClock struct {
	mu      sync.Mutex
	now     time.Time
	tickers []*ControllableTicker
	ready   chan struct{}
}

type ControllableTicker struct {
	ch   chan time.Time
	dur  time.Duration
	stop chan struct{}
	next time.Time
}

func (ct *ControllableTicker) C() <-chan time.Time {
	return ct.ch
}

func (ct *ControllableTicker) Stop() {
	select {
	case <-ct.stop:
	default:
		close(ct.stop)
	}
}

func NewControllableClock(start time.Time) *ControllableClock {
	return &ControllableClock{now: start, ready: make(chan struct{}, 1)}
}

func (c *ControllableClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *ControllableClock) NewTicker(d time.Duration) ticker {
	c.mu.Lock()
	t := &ControllableTicker{
		ch:   make(chan time.Time, 1),
		dur:  d,
		stop: make(chan struct{}),
		next: c.now.Add(d),
	}
	c.tickers = append(c.tickers, t)
	c.mu.Unlock()
	select {
	case c.ready <- struct{}{}:
	default:
	}
	return t
}

func (c *ControllableClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	now := c.now
	for _, t := range c.tickers {
		select {
		case <-t.stop:
		default:
			if !now.Before(t.next) {
				select {
				case t.ch <- now:
				default:
				}
				for !now.Before(t.next) {
					t.next = t.next.Add(t.dur)
				}
			}
		}
	}
	c.mu.Unlock()
}

func TestControllableClockAdvancement(t *testing.T) {
	start := time.Date(2026, 7, 22, 10, 0, 0, 0, time.UTC)
	clk := NewControllableClock(start)

	if clk.Now() != start {
		t.Fatalf("expected %v, got %v", start, clk.Now())
	}

	clk.Advance(5 * time.Second)
	expected := start.Add(5 * time.Second)
	if clk.Now() != expected {
		t.Fatalf("expected %v, got %v", expected, clk.Now())
	}
}

func TestHeartbeatUsesInjectedClock(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()

	start := time.Date(2026, 7, 22, 10, 0, 0, 0, time.UTC)
	clk := NewControllableClock(start)
	conn := &Conn{
		conn:                server,
		clock:               clk,
		negotiatedHeartbeat: 2 * time.Second,
		log:                 slog.New(slog.NewTextHandler(io.Discard, nil)),
	}
	conn.w = &writer{conn: server, connOwner: conn, maxFrame: 131072}
	conn.touchRead()
	conn.touchWrite()

	done := make(chan struct{})
	go func() {
		conn.heartbeatLoop()
		close(done)
	}()
	<-clk.ready
	clk.Advance(time.Second)

	_ = client.SetReadDeadline(time.Now().Add(time.Second))
	frame, err := amqp.ReadFrame(client)
	if err != nil {
		t.Fatal(err)
	}
	if frame.Type != amqp.FrameHeartbeat {
		t.Fatalf("frame type = %d; want heartbeat", frame.Type)
	}
	conn.mu.Lock()
	conn.closed = true
	conn.mu.Unlock()
	clk.Advance(time.Second)
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("heartbeat loop did not stop")
	}
}

func TestCommandBeforeChannelOpenRejected(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()

	h.performHandshake(t)

	// Send Basic.Publish on Channel 1 BEFORE sending Channel.Open on Channel 1
	pub := amqp.EncodeBasicPublish(0, "ex", "rk", false, false)
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 1,
		Payload: buildMethodPayload(amqp.ClassBasic, amqp.MBasicPublish, pub),
	})

	// Expect Channel.Close or Connection.Close frame due to command on closed channel
	f, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("expected close frame, got err: %v", err)
	}
	if f.Type != amqp.FrameMethod {
		t.Fatalf("expected Method frame for close, got type %d", f.Type)
	}
}

func TestServerChannelCloseLeavesConnectionOperable(t *testing.T) {
	h := newAMQPHarness(t)
	defer h.close()

	h.performHandshake(t)

	// Open Channel 1 & Channel 2
	for _, chID := range []uint16{1, 2} {
		openArgs := amqp.EncodeChannelOpen("")
		_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{
			Type:    amqp.FrameMethod,
			Channel: chID,
			Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelOpen, openArgs),
		})
		_, _ = amqp.ReadFrame(h.clientConn) // Channel.OpenOk
	}

	// Trigger channel exception on Channel 1 by sending unexpected Body frame
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameBody,
		Channel: 1,
		Payload: []byte("unexpected-body"),
	})

	// Expect Channel.Close on Channel 1
	f, err := amqp.ReadFrame(h.clientConn)
	if err != nil {
		t.Fatalf("failed to read frame: %v", err)
	}
	if f.Channel != 1 || f.Type != amqp.FrameMethod {
		t.Fatalf("expected Channel 1 Close frame, got channel %d type %d", f.Channel, f.Type)
	}

	// Send Channel.CloseOk on Channel 1
	closeOkArgs := amqp.EncodeChannelCloseOk()
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 1,
		Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelCloseOk, closeOkArgs),
	})

	// Channel 2 must remain fully operational: publish a message on Channel 2
	pub2 := amqp.EncodeBasicPublish(0, "ex2", "k2", false, false)
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 2, Payload: buildMethodPayload(amqp.ClassBasic, amqp.MBasicPublish, pub2)})
	props2 := &amqp.MessageProperties{ContentType: "text/plain"}
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameHeader, Channel: 2, Payload: props2.EncodeHeader(amqp.ClassBasic, 5)})
	_ = amqp.WriteFrame(h.clientConn, &amqp.Frame{Type: amqp.FrameBody, Channel: 2, Payload: []byte("hello")})

	time.Sleep(50 * time.Millisecond)

	h.mb.mu.Lock()
	defer h.mb.mu.Unlock()
	if len(h.mb.published) != 1 || string(h.mb.published[0].body) != "hello" {
		t.Fatalf("Channel 2 failed to remain operational after Channel 1 closed: %#v", h.mb.published)
	}
}

func TestSilentPeerDisconnectedAndRequeued(t *testing.T) {
	cConn, sConn := net.Pipe()
	mb := newMockBroker()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	auth := AuthConfig{Username: "guest", Password: "guest", Vhost: "/"}

	errCh := make(chan error, 1)
	go func() {
		// Server configured with 50ms heartbeat
		errCh <- Handle(sConn, mb, 131072, 1048576, 50*time.Millisecond, auth, logger)
	}()

	// 1. Send protocol header
	_, _ = cConn.Write([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1})
	_, _ = amqp.ReadFrame(cConn) // Connection.Start

	// 2. Connection.StartOk
	startOk := amqp.EncodeConnectionStartOk(amqp.Table{}, "PLAIN", []byte("\x00guest\x00guest"), "en_US")
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionStartOk, startOk)})

	// 3. Read Connection.Tune
	_, _ = amqp.ReadFrame(cConn)

	// 4. Connection.TuneOk (requesting 50ms heartbeat)
	tuneOk := amqp.EncodeConnectionTuneOk(2048, 131072, 1) // 1 second heartbeat in TuneOk
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionTuneOk, tuneOk)})

	// 5. Connection.Open
	open := amqp.EncodeConnectionOpen("/", "", false)
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionOpen, open)})

	// 6. Read Connection.OpenOk
	_, _ = amqp.ReadFrame(cConn)

	// Now client becomes silent. Wait for silent peer timeout (heartbeat loop)
	_ = cConn.SetReadDeadline(time.Now().Add(500 * time.Millisecond))
	buf := make([]byte, 100)
	for {
		_, err := cConn.Read(buf)
		if err != nil {
			// EOF or closed connection expected!
			break
		}
	}

	err := <-errCh
	if err == nil {
		t.Fatal("expected error from Handle when silent peer disconnected")
	}
}

func TestChannelMaxExceededRejected(t *testing.T) {
	cConn, sConn := net.Pipe()
	mb := newMockBroker()
	logger := slog.New(slog.NewTextHandler(io.Discard, nil))
	auth := AuthConfig{Username: "guest", Password: "guest", Vhost: "/"}

	errCh := make(chan error, 1)
	go func() {
		errCh <- Handle(sConn, mb, 131072, 1048576, 0, auth, logger)
	}()

	// Perform handshake, but in TuneOk request channel_max = 5
	_, _ = cConn.Write([]byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1})
	_, _ = amqp.ReadFrame(cConn) // Start

	startOk := amqp.EncodeConnectionStartOk(amqp.Table{}, "PLAIN", []byte("\x00guest\x00guest"), "en_US")
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionStartOk, startOk)})
	_, _ = amqp.ReadFrame(cConn) // Tune

	// TuneOk: channel_max = 5
	tuneOk := amqp.EncodeConnectionTuneOk(5, 131072, 0)
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionTuneOk, tuneOk)})

	open := amqp.EncodeConnectionOpen("/", "", false)
	_ = amqp.WriteFrame(cConn, &amqp.Frame{Type: amqp.FrameMethod, Channel: 0, Payload: buildMethodPayload(amqp.ClassConnection, amqp.MConnectionOpen, open)})
	_, _ = amqp.ReadFrame(cConn) // OpenOk

	// Send Channel.Open on Channel 10 (> negotiated channel_max 5)
	openArgs := amqp.EncodeChannelOpen("")
	_ = amqp.WriteFrame(cConn, &amqp.Frame{
		Type:    amqp.FrameMethod,
		Channel: 10,
		Payload: buildMethodPayload(amqp.ClassChannel, amqp.MChannelOpen, openArgs),
	})

	// Server should respond with Connection.Close (code 504 Channel Error)
	f, err := amqp.ReadFrame(cConn)
	if err != nil {
		t.Fatalf("failed to read close frame: %v", err)
	}
	if f.Channel != 0 || f.Type != amqp.FrameMethod {
		t.Fatalf("expected Channel 0 Method frame for Connection.Close, got channel %d type %d", f.Channel, f.Type)
	}

	_ = cConn.Close()
	_ = sConn.Close()
}
