// Package connection implements a single AMQP connection: handshake,
// channel multiplexing, heartbeat and method dispatch.
package connection

import (
	"bufio"
	"crypto/subtle"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
	"github.com/maciej/warrenmq/internal/channel"
)

var protocolHeader = []byte{'A', 'M', 'Q', 'P', 0, 0, 9, 1}

// BrokerAccess is the minimal broker surface a connection needs.
type BrokerAccess interface {
	DeclareExchange(name, etype string, passive, durable, autoDelete, internal bool, args amqp.Table) error
	DeleteExchange(name string, ifUnused bool) error
	BindQueue(queue, exchange, routingKey string, args amqp.Table) error
	UnbindQueue(queue, exchange, routingKey string, args amqp.Table) error
	DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error)
	DeleteQueue(name string, ifUnused, ifEmpty bool) (uint32, error)
	PurgeQueue(name string) (uint32, error)
	QueueStats(name string) (ready, consumers int, err error)
	AddConsumer(c *broker.Consumer) error
	RemoveConsumer(queue, tag string)
	Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) error
	Ack(queue string, seq, msgID uint64) error
	Nack(queue string, seq, msgID uint64, deliveries uint8, requeue bool) error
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

	maxFrame  uint32
	heartbeat time.Duration
	auth      AuthConfig

	closed bool
	mu     sync.Mutex
}

// AuthConfig contains the credentials and virtual host accepted by the server.
type AuthConfig struct {
	Username string
	Password string
	Vhost    string
}

type writer struct {
	conn     net.Conn
	mu       sync.Mutex
	maxFrame uint32
}

func (w *writer) WriteFrame(f *amqp.Frame) error {
	w.mu.Lock()
	defer w.mu.Unlock()
	return amqp.WriteFrame(w.conn, f)
}

func (w *writer) WriteMethod(ch uint16, classID, methodID uint16, args []byte) error {
	return w.WriteFrame(&amqp.Frame{Type: amqp.FrameMethod, Channel: ch, Payload: buildMethodPayload(classID, methodID, args)})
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
func Handle(c net.Conn, b BrokerAccess, maxFrame uint32, heartbeat time.Duration, auth AuthConfig, log *slog.Logger) error {
	conn := &Conn{
		conn: c, b: b, log: log, maxFrame: maxFrame, heartbeat: heartbeat, auth: auth,
	}
	conn.w = &writer{conn: c, maxFrame: maxFrame}
	conn.r = bufio.NewReaderSize(c, 1<<16)

	// read protocol header (8 bytes)
	hdr := make([]byte, 8)
	if _, err := io.ReadFull(conn.r, hdr); err != nil {
		return err
	}
	if string(hdr[:4]) != "AMQP" {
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

func (c *Conn) sendStart() error {
	props := amqp.Table{
		"product":  "warrenmq",
		"version":  "0.3.0",
		"platform": "go",
		"capabilities": amqp.Table{
			"authentication_failure_close": true,
			"basic.nack":                   true,
			"consumer_cancel_notify":       true,
			"publisher_confirms":           true,
		},
	}
	args := amqp.EncodeConnectionStart(0, 9, props, "PLAIN", "en_US")
	return c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionStart, args)
}

func (c *Conn) handshake() error {
	for {
		f, err := amqp.ReadFrame(c.r)
		if err != nil {
			return err
		}
		if f.Type != amqp.FrameMethod {
			return fmt.Errorf("expected method frame, got %d", f.Type)
		}
		c.log.Debug("handshake frame", "channel", f.Channel, "payload_size", len(f.Payload))
		m, err := amqp.DecodeMethod(f.Payload)
		if err != nil {
			c.log.Error("decode handshake method failed", "err", err, "payload_size", len(f.Payload))
			return err
		}
		switch t := m.(type) {
		case *amqp.ConnectionStartOk:
			if !c.authenticate(t) {
				c.b.RecordAuthFailure()
				_ = c.sendConnectionClose(403, "access refused", amqp.ClassConnection, amqp.MConnectionStartOk)
				return errors.New("access refused")
			}
			// send Tune
			args := amqp.EncodeConnectionTune(2047, c.maxFrame, uint16(c.heartbeat/time.Second))
			if err := c.w.WriteMethod(0, amqp.ClassConnection, amqp.MConnectionTune, args); err != nil {
				return err
			}
		case *amqp.ConnectionTuneOk:
			c.maxFrame = t.FrameMax
			if t.Heartbeat > 0 {
				c.heartbeat = time.Duration(t.Heartbeat) * time.Second
			}
		case *amqp.ConnectionOpen:
			if t.VirtualHost != c.auth.Vhost {
				c.b.RecordAuthFailure()
				_ = c.sendConnectionClose(403, "virtual host access refused", amqp.ClassConnection, amqp.MConnectionOpen)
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
		f, err := amqp.ReadFrame(c.r)
		if err != nil {
			return err
		}
		switch f.Type {
		case amqp.FrameHeartbeat:
			continue
		case amqp.FrameMethod:
			if err := c.handleMethod(f); err != nil {
				return err
			}
		default:
			// ignore stray frames
		}
	}
}

func (c *Conn) handleMethod(f *amqp.Frame) error {
	m, err := amqp.DecodeMethod(f.Payload)
	if err != nil {
		c.log.Error("decode method failed", "channel", f.Channel, "err", err, "payload_hex", fmt.Sprintf("%x", f.Payload))
		return err
	}
	// connection-level methods
	switch m.(type) {
	case *amqp.ConnectionClose:
		c.sendCloseOk()
		return errors.New("connection closed")
	}
	// channel-level
	ch := f.Channel
	if ch == 0 {
		return fmt.Errorf("method on channel 0 after handshake: %T", m)
	}
	chanObj := c.getOrCreateChannel(ch)
	if chanObj == nil {
		return fmt.Errorf("cannot create channel %d", ch)
	}
	return c.dispatchMethod(chanObj, m, ch)
}

func (c *Conn) getOrCreateChannel(id uint16) *channel.Channel {
	if v, ok := c.channels.Load(id); ok {
		return v.(*channel.Channel)
	}
	c.channelMu.Lock()
	defer c.channelMu.Unlock()
	if v, ok := c.channels.Load(id); ok {
		return v.(*channel.Channel)
	}
	ch := channel.New(id, c.w, c.b.(*broker.Broker), c.log)
	c.channels.Store(id, ch)
	return ch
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
	case *amqp.ExchangeDeclare:
		err := c.b.DeclareExchange(t.Exchange, t.Type, t.Passive, t.Durable, t.AutoDelete, t.Internal, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			args := amqp.EncodeExchangeDeclareOk()
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeDeclareOk, args)
		}
		return nil
	case *amqp.ExchangeDelete:
		err := c.b.DeleteExchange(t.Exchange, t.IfUnused)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeDeleteOk, amqp.EncodeExchangeDeleteOk())
		}
		return nil
	case *amqp.ExchangeBind:
		err := c.b.BindQueue(t.Destination, t.Source, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeBindOk, amqp.EncodeExchangeBindOk())
		}
		return nil
	case *amqp.ExchangeUnbind:
		err := c.b.UnbindQueue(t.Destination, t.Source, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassExchange, amqp.MExchangeUnbindOk, amqp.EncodeExchangeUnbindOk())
		}
		return nil

	case *amqp.QueueDeclare:
		c.log.Debug("QueueDeclare", "queue", t.Queue, "passive", t.Passive, "durable", t.Durable, "exclusive", t.Exclusive, "autoDelete", t.AutoDelete, "noWait", t.NoWait)
		name, err := c.b.DeclareQueue(t.Queue, t.Passive, t.Durable, t.Exclusive, t.AutoDelete, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			ready, consumers, _ := c.b.QueueStats(name)
			args := amqp.EncodeQueueDeclareOk(name, uint32(ready), uint32(consumers))
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueDeclareOk, args)
		}
		return nil
	case *amqp.QueueBind:
		err := c.b.BindQueue(t.Queue, t.Exchange, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueBindOk, amqp.EncodeQueueBindOk())
		}
		return nil
	case *amqp.QueueUnbind:
		err := c.b.UnbindQueue(t.Queue, t.Exchange, t.RoutingKey, t.Arguments)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueueUnbindOk, amqp.EncodeQueueUnbindOk())
	case *amqp.QueuePurge:
		count, err := c.b.PurgeQueue(t.Queue)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
		}
		if !t.NoWait {
			return c.w.WriteMethod(channelID, amqp.ClassQueue, amqp.MQueuePurgeOk, amqp.EncodeQueuePurgeOk(count))
		}
		return nil
	case *amqp.QueueDelete:
		count, err := c.b.DeleteQueue(t.Queue, t.IfUnused, t.IfEmpty)
		if err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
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
			Tag: tag, Queue: t.Queue, Channel: ch, NoAck: t.NoAck, Exclusive: t.Exclusive,
		}
		if err := c.b.AddConsumer(con); err != nil {
			return c.sendChannelClose(channelID, 404, err.Error(), t.ClassID(), t.MethodID())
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
	case *amqp.BasicPublish:
		c.log.Debug("BasicPublish", "exchange", t.Exchange, "routing_key", t.RoutingKey, "channel", channelID)
		// read content header + body frames
		return c.readPublishBody(ch, t, channelID)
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

// readPublishBody reads the content header and body frames that follow a
// Basic.Publish, then publishes the message.
func (c *Conn) readPublishBody(ch *channel.Channel, p *amqp.BasicPublish, channelID uint16) error {
	publishSeq, confirms := ch.BeginPublish()
	f, err := amqp.ReadFrame(c.r)
	if err != nil {
		return err
	}
	if f.Type != amqp.FrameHeader {
		return fmt.Errorf("expected header frame, got %d", f.Type)
	}
	_, bodySize, props, err := amqp.DecodeHeader(f.Payload)
	if err != nil {
		return err
	}
	body := make([]byte, 0, bodySize)
	for uint64(len(body)) < bodySize {
		bf, err := amqp.ReadFrame(c.r)
		if err != nil {
			return err
		}
		if bf.Type != amqp.FrameBody {
			// unexpected frame; abort
			return fmt.Errorf("expected body frame, got %d", bf.Type)
		}
		body = append(body, bf.Payload...)
	}
	if err := c.b.Publish(p.Exchange, p.RoutingKey, props, body); err != nil {
		if confirms {
			ch.NackConfirm(publishSeq)
			return nil
		}
		return c.sendChannelClose(channelID, 404, err.Error(), p.ClassID(), p.MethodID())
	}
	if confirms {
		ch.AckConfirm(publishSeq)
		c.b.RecordConfirm(p.Exchange, p.RoutingKey, props)
	}
	return nil
}

func (c *Conn) sendChannelClose(ch uint16, code uint16, text string, classID, methodID uint16) error {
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
	t := time.NewTicker(c.heartbeat)
	defer t.Stop()
	for range t.C {
		c.mu.Lock()
		if c.closed {
			c.mu.Unlock()
			return
		}
		err := c.w.WriteFrame(&amqp.Frame{Type: amqp.FrameHeartbeat, Channel: 0})
		c.mu.Unlock()
		if err != nil {
			return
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
	_ = c.conn.Close()
}
