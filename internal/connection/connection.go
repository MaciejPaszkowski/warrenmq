// Package connection implements a single AMQP connection: handshake,
// channel multiplexing, heartbeat and method dispatch.
package connection

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/channel"
	"github.com/maciej/warrenmq/internal/version"
)

var protocolHeader = []byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}

var errChannelExceptionSent = errors.New("channel exception sent")

type handshakeState uint8

const (
	handshakeExpectStartOk handshakeState = iota
	handshakeExpectTuneOk
	handshakeExpectOpen
)

type ticker interface {
	C() <-chan time.Time
	Stop()
}

type clock interface {
	Now() time.Time
	NewTicker(time.Duration) ticker
}

type systemClock struct{}

func (systemClock) Now() time.Time { return time.Now() }

func (systemClock) NewTicker(d time.Duration) ticker {
	return systemTicker{Ticker: time.NewTicker(d)}
}

type systemTicker struct {
	*time.Ticker
}

func (t systemTicker) C() <-chan time.Time { return t.Ticker.C }

// BrokerAccess is the minimal broker surface a connection needs.
type BrokerAccess interface {
	DeclareExchange(name, etype string, passive, durable, autoDelete, internal bool, args amqp.Table) error
	DeleteExchange(name string, ifUnused bool) error
	BindQueueFor(sessionID, queue, exchange, routingKey string, args amqp.Table) error
	UnbindQueueFor(sessionID, queue, exchange, routingKey string, args amqp.Table) error
	DeclareQueueFor(sessionID, name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error)
	DeleteQueueFor(sessionID, name string, ifUnused, ifEmpty bool) (uint32, error)
	PurgeQueueFor(sessionID, name string) (uint32, error)
	QueueStatsFor(sessionID, name string) (ready, consumers int, err error)
	AddConsumerFor(sessionID string, c *broker.Consumer) error
	RemoveConsumer(queue, tag string)
	Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) (int, error)
	GetFor(sessionID, queue string) (*broker.GetDelivery, error)
	RollbackGet(delivery *broker.GetDelivery) error
	ReleaseSession(sessionID string)
	Ack(queue string, seq, msgID uint64) error
	Nack(queue string, seq, msgID uint64, deliveries uint32, requeue bool) error
	Redeliver(queueName, consumerTag string, deliveryTag, seq, msgID uint64, deliveries uint32) error
	Notify() <-chan struct{}
	Dispatch()
	RecordConfirm(exchange, routingKey string, props *amqp.MessageProperties)
	RecordAuthFailure()
}

// Conn wraps a net.Conn and manages its AMQP channels.
type Conn struct {
	conn      net.Conn
	w         *writer
	r         *bufio.Reader
	b         BrokerAccess
	log       *slog.Logger
	channels  sync.Map
	channelMu sync.Mutex
	nextChan  uint16

	offeredFrameMax      uint32
	offeredChannelMax    uint16
	offeredHeartbeat     time.Duration
	negotiatedFrameMax   uint32
	negotiatedChannelMax uint16
	negotiatedHeartbeat  time.Duration

	maxFrame       uint32
	maxMessageSize uint32
	heartbeat      time.Duration
	auth           AuthConfig
	sessionID      string

	lastReadNano  int64
	lastWriteNano int64
	clock         clock

	closed bool
	mu     sync.Mutex
}

func (c *Conn) touchRead() {
	atomic.StoreInt64(&c.lastReadNano, c.now().UnixNano())
}

func (c *Conn) touchWrite() {
	atomic.StoreInt64(&c.lastWriteNano, c.now().UnixNano())
}

func (c *Conn) now() time.Time {
	if c.clock == nil {
		return time.Now()
	}
	return c.clock.Now()
}

// AuthConfig contains the credentials and virtual host accepted by the server.
type AuthConfig struct {
	Username string
	Password string
	Vhost    string
}

type writer struct {
	conn      net.Conn
	connOwner *Conn
	mu        sync.Mutex
	maxFrame  uint32
}

func (w *writer) maxPayload() uint32 {
	if w.maxFrame == 0 {
		return math.MaxUint32
	}
	if w.maxFrame > 8 {
		return w.maxFrame - 8
	}
	return 0
}

func (w *writer) SetMaxFrame(maxFrame uint32) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.maxFrame = maxFrame
}

func (w *writer) WriteFrame(f *amqp.Frame) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.writeFrameLocked(f)
}

func (w *writer) writeFrameLocked(f *amqp.Frame) error {
	if w.connOwner != nil {
		w.connOwner.touchWrite()
	}
	maxP := w.maxPayload()
	if uint64(len(f.Payload)) > uint64(maxP) {
		return fmt.Errorf("%w: frame type %d has %d payload bytes, max allowed %d", amqp.ErrFrameTooLarge, f.Type, len(f.Payload), maxP)
	}
	return amqp.WriteFrame(w.conn, f)
}

func (w *writer) WriteMethod(ch uint16, classID, methodID uint16, args []byte) error {
	return w.WriteFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: ch, Payload: buildMethodPayload(classID, methodID, args)})
}

func (w *writer) WriteContent(ch uint16, classID, methodID uint16, methodArgs []byte, props *amqp.MessageProperties, body []byte) error {
	w.mu.Lock()
	defer w.mu.Unlock()

	// 1. Method Frame
	methodPayload := buildMethodPayload(classID, methodID, methodArgs)
	if err := w.writeFrameLocked(&amqp.Frame{Type: amqp.FrameMethod, Channel: ch, Payload: methodPayload}); err != nil {
		return err
	}

	// 2. Content Header Frame
	if props == nil {
		props = &amqp.MessageProperties{}
	}
	headerPayload := props.EncodeHeader(classID, uint64(len(body)))
	if err := w.writeFrameLocked(&amqp.Frame{Type: amqp.FrameHeader, Channel: ch, Payload: headerPayload}); err != nil {
		return err
	}

	// 3. Body frames. A zero-length content body is represented by the header
	// alone; sending an empty body frame would become the next protocol frame.
	maxP := w.maxPayload()
	if len(body) == 0 {
		return nil
	}
	if maxP == 0 {
		return fmt.Errorf("%w: body frames have no available payload", amqp.ErrFrameTooLarge)
	}
	for offset := 0; offset < len(body); {
		end := offset + int(maxP)
		if end > len(body) {
			end = len(body)
		}
		if err := amqp.WriteFrame(w.conn, &amqp.Frame{
			Type:    amqp.FrameBody,
			Channel: ch,
			Payload: body[offset:end],
		}); err != nil {
			return err
		}
		offset = end
	}
	return nil
}

func (w *writer) FrameMax() uint32 { return w.maxFrame }

func buildMethodPayload(classID, methodID uint16, args []byte) []byte {
	p := make([]byte, 4+len(args))
	p[0] = byte(classID >> 8)
	p[1] = byte(classID)
	p[2] = byte(methodID >> 8)
	p[3] = byte(methodID)
	copy(p[4:], args)
	return p
}

// Handle starts serving a single connection. It blocks until the client
// disconnects or an error occurs.
func Handle(c net.Conn, b BrokerAccess, maxFrame, maxMessageSize uint32, heartbeat time.Duration, auth AuthConfig, log *slog.Logger) error {
	sessionID, err := generateSessionID()
	if err != nil {
		return err
	}
	conn := &Conn{
		conn:              c,
		b:                 b,
		log:               log,
		offeredFrameMax:   maxFrame,
		offeredChannelMax: 2047,
		offeredHeartbeat:  heartbeat,
		maxFrame:          maxFrame,
		maxMessageSize:    maxMessageSize,
		heartbeat:         heartbeat,
		auth:              auth,
		sessionID:         sessionID,
		clock:             systemClock{},
	}
	conn.w = &writer{conn: c, connOwner: conn, maxFrame: maxFrame}
	conn.r = bufio.NewReaderSize(c, 1<<16)

	// read protocol header (8 bytes exact match)
	hdr := make([]byte, 8)
	if _, err := io.ReadFull(conn.r, hdr); err != nil {
		return err
	}
	conn.touchRead()
	if !bytes.Equal(hdr, []byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}) {
		return errors.New("invalid protocol header")
	}

	if err := conn.sendStart(); err != nil {
		return err
	}
	if err := conn.handshake(); err != nil {
		return err
	}

	defer conn.cleanup()

	// heartbeat ticker
	if conn.heartbeat > 0 {
		go conn.heartbeatLoop()
	}

	return conn.serve()
}

func generateSessionID() (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate connection ID: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(random), nil
}

func (c *Conn) sendStart() error {
	props := amqp.Table{
		"product":  "warrenmq",
		"version":  version.Product,
		"platform": "go",
		"capabilities": amqp.Table{
			"authentication_failure_close": true,
			"basic.nack":                   true,
			"publisher_confirms":           true,
		},
	}
	args := amqp.EncodeConnectionStart(0, 9, props, "PLAIN", "en_US")
	return c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionStart, args)
}

func (c *Conn) handshake() error {
	state := handshakeExpectStartOk
	for {
		f, err := amqp.ReadFrame(c.r, c.maxFrame)
		if err != nil {
			return err
		}
		c.touchRead()
		if f.Type != amqp.FrameMethod {
			return fmt.Errorf("expected method frame, got %d", f.Type)
		}
		if f.Channel != 0 {
			return fmt.Errorf("handshake method on channel %d", f.Channel)
		}
		c.log.Debug("handshake frame", "channel", f.Channel, "payload_size", len(f.Payload))
		m, err := amqp.DecodeMethod(f.Payload)
		if err != nil {
			c.log.Error("decode handshake method failed", "err", err, "payload_size", len(f.Payload))
			return err
		}
		switch t := m.(type) {
		case *amqp.ConnectionStartOk:
			if state != handshakeExpectStartOk {
				return c.failHandshake(t, "Connection.StartOk received out of order")
			}
			if !c.authenticate(t) {
				c.b.RecordAuthFailure()
				_ = c.sendConnectionClose(amqp.ReplyAccessRefused, "access refused", amqp.ClassConnection, amqp.MConnectionStartOk)
				return errors.New("access refused")
			}
			// send Tune with server offered parameters
			args := amqp.EncodeConnectionTune(c.offeredChannelMax, c.offeredFrameMax, uint16(c.offeredHeartbeat/time.Second))
			if err := c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionTune, args); err != nil {
				return err
			}
			state = handshakeExpectTuneOk
		case *amqp.ConnectionTuneOk:
			if state != handshakeExpectTuneOk {
				return c.failHandshake(t, "Connection.TuneOk received out of order")
			}
			// FrameMax negotiation
			c.negotiatedFrameMax = negotiateUint32(c.offeredFrameMax, t.FrameMax)
			if c.negotiatedFrameMax > 0 && c.negotiatedFrameMax < 4096 {
				_ = c.sendConnectionClose(amqp.ReplyFrameError, "frame_max too small, minimum is 4096", amqp.ClassConnection, amqp.MConnectionTuneOk)
				return errors.New("frame_max too small")
			}

			// ChannelMax negotiation
			c.negotiatedChannelMax = negotiateUint16(c.offeredChannelMax, t.ChannelMax)

			// Heartbeat negotiation
			clientHB := time.Duration(t.Heartbeat) * time.Second
			if c.offeredHeartbeat == 0 || clientHB == 0 {
				if c.offeredHeartbeat == 0 && clientHB == 0 {
					c.negotiatedHeartbeat = 0
				} else if c.offeredHeartbeat > 0 {
					c.negotiatedHeartbeat = c.offeredHeartbeat
				} else {
					c.negotiatedHeartbeat = clientHB
				}
			} else {
				c.negotiatedHeartbeat = min(c.offeredHeartbeat, clientHB)
			}

			c.maxFrame = c.negotiatedFrameMax
			c.heartbeat = c.negotiatedHeartbeat
			c.w.SetMaxFrame(c.negotiatedFrameMax)
			state = handshakeExpectOpen

		case *amqp.ConnectionOpen:
			if state != handshakeExpectOpen {
				return c.failHandshake(t, "Connection.Open received out of order")
			}
			if t.VirtualHost != c.auth.Vhost {
				c.b.RecordAuthFailure()
				_ = c.sendConnectionClose(amqp.ReplyAccessRefused, "virtual host access refused", amqp.ClassConnection, amqp.MConnectionOpen)
				return errors.New("virtual host access refused")
			}
			args := amqp.EncodeConnectionOpenOk([]byte(""))
			if err := c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionOpenOk, args); err != nil {
				return err
			}
			return nil
		case *amqp.ConnectionClose:
			c.sendCloseOk()
			return errors.New("connection closed by client")
		default:
			return fmt.Errorf("unexpected method during handshake: %T", m)
		}
	}
}

func (c *Conn) failHandshake(m amqp.Method, message string) error {
	_ = c.sendConnectionClose(amqp.ReplyCommandInvalid, message, m.ClassID(), m.MethodID())
	return errors.New(message)
}

func negotiateUint32(server, client uint32) uint32 {
	if server == 0 {
		return client
	}
	if client == 0 {
		return server
	}
	return min(server, client)
}

func negotiateUint16(server, client uint16) uint16 {
	if server == 0 {
		return client
	}
	if client == 0 {
		return server
	}
	return min(server, client)
}

func (c *Conn) authenticate(start *amqp.ConnectionStartOk) bool {
	if start.Mechanism != "PLAIN" {
		return false
	}
	response := start.Response
	first := -1
	second := -1
	for i, value := range response {
		if value != 0 {
			continue
		}
		if first == -1 {
			first = i
		} else {
			second = i
			break
		}
	}
	if first < 0 || second < 0 || second == len(response)-1 && c.auth.Password != "" {
		return false
	}
	username := response[first+1 : second]
	password := response[second+1:]
	return subtle.ConstantTimeCompare(username, []byte(c.auth.Username)) == 1 &&
		subtle.ConstantTimeCompare(password, []byte(c.auth.Password)) == 1
}

func (c *Conn) serve() error {
	for {
		f, err := amqp.ReadFrame(c.r, c.maxFrame)
		if err != nil {
			return err
		}
		c.touchRead()
		if f.Type == amqp.FrameHeartbeat {
			continue
		}
		if f.Channel == 0 {
			if f.Type == amqp.FrameMethod {
				if err := c.handleChannel0Method(f); err != nil {
					return err
				}
			}
			continue
		}

		ch, err := c.channelForFrame(f)
		if err != nil {
			if errors.Is(err, errChannelExceptionSent) {
				continue
			}
			return err
		}
		m, err := ch.ProcessFrame(f, c.b, c.maxMessageSize)
		if err != nil {
			c.log.Debug("channel frame process error", "channel", f.Channel, "err", err)
			code, classID, methodID := uint16(amqp.ReplyUnexpectedFrame), uint16(0), uint16(0)
			var protocolErr *channel.ProtocolError
			if errors.As(err, &protocolErr) {
				code, classID, methodID = protocolErr.Code, protocolErr.ClassID, protocolErr.MethodID
			}
			_ = c.sendChannelClose(f.Channel, code, err.Error(), classID, methodID)
			ch.Close()
			continue
		}
		if m != nil {
			if err := c.dispatchMethod(ch, m, f.Channel); err != nil {
				return err
			}
		}
	}
}

func (c *Conn) handleChannel0Method(f *amqp.Frame) error {
	m, err := amqp.DecodeMethod(f.Payload)
	if err != nil {
		c.log.Error("decode method failed", "channel", 0, "err", err)
		return err
	}
	switch t := m.(type) {
	case *amqp.ConnectionClose:
		c.sendCloseOk()
		return errors.New("connection closed by client")
	case *amqp.ConnectionCloseOk:
		return errors.New("connection closed ok")
	default:
		return fmt.Errorf("unexpected method on channel 0: %T", t)
	}
}

func (c *Conn) channelForFrame(f *amqp.Frame) (*channel.Channel, error) {
	id := f.Channel
	if c.negotiatedChannelMax > 0 && id > c.negotiatedChannelMax {
		c.log.Error("channel ID exceeds negotiated channel_max", "channel", id, "max", c.negotiatedChannelMax)
		_ = c.sendConnectionClose(amqp.ReplyChannelError, fmt.Sprintf("channel_max %d exceeded", c.negotiatedChannelMax), amqp.ClassChannel, amqp.MChannelOpen)
		return nil, fmt.Errorf("channel %d exceeds negotiated channel_max", id)
	}
	if v, ok := c.channels.Load(id); ok {
		return v.(*channel.Channel), nil
	}

	if f.Type != amqp.FrameMethod {
		return nil, c.rejectUnopenedChannel(id, 0, 0)
	}
	m, err := amqp.DecodeMethod(f.Payload)
	if err != nil {
		return nil, c.rejectUnopenedChannel(id, 0, 0)
	}
	if _, ok := m.(*amqp.ChannelOpen); !ok {
		return nil, c.rejectUnopenedChannel(id, m.ClassID(), m.MethodID())
	}

	c.channelMu.Lock()
	defer c.channelMu.Unlock()
	if v, ok := c.channels.Load(id); ok {
		return v.(*channel.Channel), nil
	}
	ch := channel.New(id, c.w, c.b, c.log)
	c.channels.Store(id, ch)
	return ch, nil
}

func (c *Conn) rejectUnopenedChannel(id, classID, methodID uint16) error {
	ch := channel.New(id, c.w, c.b, c.log)
	ch.SetState(channel.ChannelStateClosing)
	c.channels.Store(id, ch)
	if err := c.sendChannelClose(id, amqp.ReplyChannelError, "channel is not open", classID, methodID); err != nil {
		c.channels.Delete(id)
		return err
	}
	return errChannelExceptionSent
}

func (c *Conn) dispatchMethod(ch *channel.Channel, m amqp.Method, channelID uint16) error {
	c.log.Debug("method", "channel", channelID, "type", fmt.Sprintf("%T", m))
	switch t := m.(type) {
	case *amqp.ChannelOpen:
		args := amqp.EncodeChannelOpenOk([]byte(""))
		return c.w.WriteMethod(channelID, amqp.ClassChannel, amqp.MChannelOpenOk, args)
	case *amqp.ChannelClose:
		args := amqp.EncodeChannelCloseOk()
		if err := c.w.WriteMethod(channelID, amqp.ClassChannel, amqp.MChannelCloseOk, args); err != nil {
			return err
		}
		ch.Close()
		c.channels.Delete(channelID)
		return nil
	case *amqp.ChannelCloseOk:
		ch.Close()
		c.channels.Delete(channelID)
		return nil
	case *amqp.ExchangeDeclare:
		err := c.b.DeclareExchange(t.Exchange, t.Type, t.Passive, t.Durable, t.AutoDelete, t.Internal, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			args := amqp.EncodeExchangeDeclareOk()
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeDeclareOk, args)
		}
		return nil
	case *amqp.ExchangeDelete:
		err := c.b.DeleteExchange(t.Exchange, t.IfUnused)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeDeleteOk, amqp.EncodeExchangeDeleteOk())
		}
		return nil
	case *amqp.ExchangeBind:
		return c.sendChannelClose(channelID, amqp.ReplyNotImplemented, "exchange-to-exchange bindings are not supported", t.ClassID(), t.MethodID())
	case *amqp.ExchangeUnbind:
		return c.sendChannelClose(channelID, amqp.ReplyNotImplemented, "exchange-to-exchange bindings are not supported", t.ClassID(), t.MethodID())

	case *amqp.QueueDeclare:
		c.log.Debug("QueueDeclare", "queue", t.Queue, "passive", t.Passive, "durable", t.Durable, "exclusive", t.Exclusive, "autoDelete", t.AutoDelete, "noWait", t.NoWait)
		name, err := c.b.DeclareQueueFor(c.sessionID, t.Queue, t.Passive, t.Durable, t.Exclusive, t.AutoDelete, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			ready, consumers, _ := c.b.QueueStatsFor(c.sessionID, name)
			args := amqp.EncodeQueueDeclareOk(name, uint32(ready), uint32(consumers))
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueDeclareOk, args)
		}
		return nil
	case *amqp.QueueBind:
		err := c.b.BindQueueFor(c.sessionID, t.Queue, t.Exchange, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueBindOk, amqp.EncodeQueueBindOk())
		}
		return nil
	case *amqp.QueueUnbind:
		err := c.b.UnbindQueueFor(c.sessionID, t.Queue, t.Exchange, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueUnbindOk, amqp.EncodeQueueUnbindOk())
	case *amqp.QueuePurge:
		count, err := c.b.PurgeQueueFor(c.sessionID, t.Queue)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueuePurgeOk, amqp.EncodeQueuePurgeOk(count))
		}
		return nil
	case *amqp.QueueDelete:
		count, err := c.b.DeleteQueueFor(c.sessionID, t.Queue, t.IfUnused, t.IfEmpty)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueDeleteOk, amqp.EncodeQueueDeleteOk(count))
		}
		return nil

	case *amqp.BasicQos:
		if t.PrefetchSize != 0 {
			return c.sendChannelClose(channelID, 540, "prefetch-size is not supported", t.ClassID(), t.MethodID())
		}
		ch.SetQoS(t.PrefetchCount, t.Global)
		return c.w.WriteMethod(channelID, amqp.ClassBasic, amqp.MBasicQosOk, amqp.EncodeBasicQosOk())
	case *amqp.BasicConsume:
		c.log.Debug("BasicConsume", "queue", t.Queue, "tag", t.ConsumerTag, "no_ack", t.NoAck, "channel", channelID)
		tag := t.ConsumerTag
		if tag == "" {
			tag = fmt.Sprintf("amq.ctag-%d", time.Now().UnixNano())
		}
		con := &broker.Consumer{
			Tag: tag, Queue: t.Queue, Channel: ch, NoAck: t.NoAck, Exclusive: t.Exclusive, SessionID: c.sessionID,
		}
		if err := c.b.AddConsumerFor(c.sessionID, con); err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		ch.RegisterConsumer(con)
		if !t.NoWait {
			if err := c.w.WriteMethod(channelID, amqp.ClassBasic, amqp.MBasicConsumeOk, amqp.EncodeBasicConsumeOk(tag)); err != nil {
				return err
			}
		}
		// trigger delivery
		c.b.Dispatch()
		return nil
	case *amqp.BasicCancel:
		ch.CancelConsumer(t.ConsumerTag)
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassBasic, amqp.MBasicCancelOk, amqp.EncodeBasicCancelOk(t.ConsumerTag))
		}
		return nil
	case *amqp.BasicGet:
		delivery, err := c.b.GetFor(c.sessionID, t.Queue)
		if err != nil {
			return c.sendChannelClose(channelID, brokerReplyCode(err), err.Error(), t.ClassID(), t.MethodID())
		}
		if delivery == nil {
			return c.w.WriteMethod(channelID, amqp.ClassBasic, amqp.MBasicGetEmpty, amqp.EncodeBasicGetEmpty(""))
		}
		deliveryTag := uint64(0)
		if !t.NoAck {
			deliveryTag = ch.ReserveGetUnacked(delivery.Queue, delivery.Seq, delivery.MsgID, delivery.Deliveries)
		}
		args := amqp.EncodeBasicGetOk(deliveryTag, delivery.Redelivered, delivery.Exchange, delivery.RoutingKey, delivery.MessageCount)
		if err := c.w.WriteContent(channelID, amqp.ClassBasic, amqp.MBasicGetOk, args, delivery.Properties, delivery.Body); err != nil {
			if !t.NoAck {
				ch.ReleaseUnacked(deliveryTag)
			}
			if rollbackErr := c.b.RollbackGet(delivery); rollbackErr != nil {
				return errors.Join(err, rollbackErr)
			}
			return err
		}
		if t.NoAck {
			if err := c.b.Ack(delivery.Queue, delivery.Seq, delivery.MsgID); err != nil {
				return err
			}
		}
		return nil
	case *amqp.BasicAck:
		if err := ch.Ack(t.DeliveryTag, t.Multiple); err != nil {
			return c.sendChannelClose(channelID, 406, err.Error(), t.ClassID(), t.MethodID())
		}
		return nil
	case *amqp.BasicNack:
		if err := ch.Nack(t.DeliveryTag, t.Multiple, t.Requeue); err != nil {
			return c.sendChannelClose(channelID, 406, err.Error(), t.ClassID(), t.MethodID())
		}
		return nil
	case *amqp.BasicReject:
		c.log.Debug("BasicReject", "delivery_tag", t.DeliveryTag, "requeue", t.Requeue, "channel", channelID)
		if err := ch.Reject(t.DeliveryTag, t.Requeue); err != nil {
			return c.sendChannelClose(channelID, 406, err.Error(), t.ClassID(), t.MethodID())
		}
		return nil
	case *amqp.BasicRecover:
		if err := ch.Recover(t.Requeue); err != nil {
			return c.sendChannelClose(channelID, 540, err.Error(), t.ClassID(), t.MethodID())
		}
		return c.w.WriteMethod(channelID, amqp.ClassBasic, amqp.MBasicRecoverOk, amqp.EncodeBasicRecoverOk())
	case *amqp.ConfirmSelect:
		ch.EnableConfirm()
		if t.NoWait {
			return nil
		}
		return c.w.WriteMethod(channelID, amqp.ClassConfirm, amqp.MConfirmSelectOk, amqp.EncodeConfirmSelectOk())
	}
	return fmt.Errorf("unhandled method %T", m)
}

func brokerReplyCode(err error) uint16 {
	switch {
	case errors.Is(err, broker.ErrAccessRefused):
		return amqp.ReplyAccessRefused
	case errors.Is(err, broker.ErrResourceLocked):
		return amqp.ReplyResourceLocked
	case errors.Is(err, broker.ErrNotFound):
		return amqp.ReplyNotFound
	case errors.Is(err, broker.ErrPreconditionFailed), errors.Is(err, broker.ErrAlreadyExists):
		return amqp.ReplyPreconditionFailed
	default:
		return amqp.ReplyInternalError
	}
}

func (c *Conn) sendChannelClose(ch uint16, code uint16, text string, classID, methodID uint16) error {
	if chanObj, ok := c.channels.Load(ch); ok {
		chanObj.(*channel.Channel).SetState(channel.ChannelStateClosing)
	}
	args := amqp.EncodeChannelClose(code, text, classID, methodID)
	return c.w.WriteMethod(ch, amqp.ClassChannel, amqp.MChannelClose, args)
}

func (c *Conn) sendCloseOk() error {
	return c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionCloseOk, nil)
}

func (c *Conn) sendConnectionClose(code uint16, text string, classID, methodID uint16) error {
	args := amqp.EncodeConnectionClose(code, text, classID, methodID)
	return c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionClose, args)
}

func (c *Conn) heartbeatLoop() {
	hb := c.negotiatedHeartbeat
	if hb <= 0 {
		return
	}
	interval := hb / 2
	if interval <= 0 {
		interval = 500 * time.Millisecond
	}
	ticker := c.clock.NewTicker(interval)
	defer ticker.Stop()

	for range ticker.C() {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		c.mu.Unlock()

		now := c.now().UnixNano()
		lastRead := atomic.LoadInt64(&c.lastReadNano)
		lastWrite := atomic.LoadInt64(&c.lastWriteNano)

		// 1. Silent peer timeout: 2x negotiated heartbeat interval
		if lastRead > 0 && now-lastRead >= int64(hb*2) {
			c.log.Warn("peer heartbeat timeout, closing connection", "remote", c.conn.RemoteAddr())
			_ = c.conn.Close()
			return
		}

		// 2. Outbound heartbeat: send if no write for 1x interval
		if lastWrite == 0 || now-lastWrite >= int64(interval) {
			err := c.w.WriteFrame(&amqp.Frame{Type: amqp.FrameHeartbeat, Channel: 0})
			if err != nil {
				c.log.Debug("heartbeat write failed, closing connection", "err", err)
				_ = c.conn.Close()
				return
			}
		}
	}
}

func (c *Conn) cleanup() {
	c.mu.Lock()
	c.closed = true
	c.mu.Unlock()
	c.channels.Range(func(_, v interface{}) bool {
		v.(*channel.Channel).Close()
		return true
	})
	c.b.ReleaseSession(c.sessionID)
	_ = c.conn.Close()
}
