// Package channel implements a single AMQP channel: it tracks delivery
// tags, dispatches inbound methods to the broker and writes outbound
// methods/content frames to the connection writer.
package channel

import (
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
)

// Writer is the interface used by a channel to push frames back to the client.
type Writer interface {
	WriteFrame(f *amqp.Frame) error
	WriteMethod(channel uint16, classID, methodID uint16, args []byte) error
	FrameMax() uint32
}

// Channel is an AMQP channel scoped to a connection.
type Channel struct {
	id          uint16
	w           Writer
	broker      *broker.Broker
	log         *slog.Logger

	mu           sync.Mutex
	nextDelivery uint64
	closed       atomic.Bool

	// unacked maps delivery-tag -> {queue, seq, msgID} for ack/nack handling.
	unacked map[uint64]*unackedRecord

	prefetchCount uint16
	consumers     map[string]*broker.Consumer
	confirmMode   bool
	publishSeq    uint64
}

type unackedRecord struct {
	queue string
	seq    uint64
	msgID  uint64
}

// New creates a channel.
func New(id uint16, w Writer, b *broker.Broker, log *slog.Logger) *Channel {
	return &Channel{
		id:       id,
		w:        w,
		broker:   b,
		log:      log,
		unacked:  make(map[uint64]*unackedRecord),
		consumers: make(map[string]*broker.Consumer),
	}
}

// ID returns the channel id.
func (c *Channel) ID() uint16 { return c.id }

// NextDeliveryTag returns a monotonically increasing delivery tag.
func (c *Channel) NextDeliveryTag() uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextDelivery++
	return c.nextDelivery
}

// AckConfirm sends a publisher-confirm Basic.Ack back to the client with
// the given publish sequence number (only meaningful in confirm mode).
func (c *Channel) AckConfirm(deliveryTag uint64) {
	w := amqp.NewWriter()
	w.WriteUint64(deliveryTag)
	w.WriteUint8(0) // multiple = false
	_ = c.w.WriteMethod(c.id, amqp.ClassBasic, amqp.MBasicAck, w.Bytes())
}

// Deliver sends a Basic.Deliver followed by content header + body frames.
func (c *Channel) Deliver(consumerTag string, deliveryTag uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error {
	if c.closed.Load() {
		return fmt.Errorf("channel closed")
	}
	args := amqp.EncodeBasicDeliver(consumerTag, deliveryTag, redelivered, exchange, routingKey)
	if err := c.w.WriteMethod(c.id, amqp.ClassBasic, amqp.MBasicDeliver, args); err != nil {
		return err
	}
	bodySize := uint64(len(body))
	header := props.EncodeHeader(amqp.ClassBasic, bodySize)
	if err := c.w.WriteFrame(&amqp.Frame{Type: amqp.FrameHeader, Channel: c.id, Payload: header}); err != nil {
		return err
	}
	maxFrame := int(c.w.FrameMax())
	if maxFrame <= 8 {
		maxFrame = 131072
	}
	for len(body) > 0 {
		n := len(body)
		if n > maxFrame {
			n = maxFrame
		}
		if err := c.w.WriteFrame(&amqp.Frame{Type: amqp.FrameBody, Channel: c.id, Payload: body[:n]}); err != nil {
			return err
		}
		body = body[n:]
	}
	return nil
}

// TrackUnacked records an in-flight delivery so Ack/Nack can resolve it.
func (c *Channel) TrackUnacked(deliveryTag uint64, queue string, seq, msgID uint64) {
	c.mu.Lock()
	c.unacked[deliveryTag] = &unackedRecord{queue: queue, seq: seq, msgID: msgID}
	c.mu.Unlock()
}

// Ack handles a Basic.Ack from the consumer (confirming a delivery).
func (c *Channel) Ack(deliveryTag uint64, multiple bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if multiple {
		var keys []uint64
		for k := range c.unacked {
			if k <= deliveryTag {
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			r := c.unacked[k]
			delete(c.unacked, k)
			c.broker.Ack(r.queue, r.seq, r.msgID)
		}
		return
	}
	r, ok := c.unacked[deliveryTag]
	if !ok {
		return
	}
	delete(c.unacked, deliveryTag)
	c.broker.Ack(r.queue, r.seq, r.msgID)
}

// Nack handles a Basic.Nack from the consumer.
func (c *Channel) Nack(deliveryTag uint64, multiple, requeue bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if multiple {
		var keys []uint64
		for k := range c.unacked {
			if k <= deliveryTag {
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			r := c.unacked[k]
			delete(c.unacked, k)
			c.broker.Nack(r.queue, r.seq, r.msgID, requeue)
		}
		return
	}
	r, ok := c.unacked[deliveryTag]
	if !ok {
		return
	}
	delete(c.unacked, deliveryTag)
	c.broker.Nack(r.queue, r.seq, r.msgID, requeue)
}

// Reject handles a Basic.Reject (single delivery).
func (c *Channel) Reject(deliveryTag uint64, requeue bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	r, ok := c.unacked[deliveryTag]
	if !ok {
		return
	}
	delete(c.unacked, deliveryTag)
	c.broker.Nack(r.queue, r.seq, r.msgID, requeue)
}

// Close cleans up consumers and unacked messages.
func (c *Channel) Close() {
	c.closed.Store(true)
	c.mu.Lock()
	for tag, con := range c.consumers {
		if con != nil {
			c.broker.RemoveConsumer(con.Queue, tag)
		}
	}
	for _, r := range c.unacked {
		// requeue unacked messages on channel close
		c.broker.Nack(r.queue, r.seq, r.msgID, true)
	}
	c.unacked = make(map[uint64]*unackedRecord)
	c.mu.Unlock()
}

// CancelConsumer removes a consumer by tag.
func (c *Channel) CancelConsumer(tag string) {
	c.mu.Lock()
	con, ok := c.consumers[tag]
	if ok {
		delete(c.consumers, tag)
	}
	c.mu.Unlock()
	if con != nil {
		c.broker.RemoveConsumer(con.Queue, tag)
	}
}

// RegisterConsumer remembers a consumer on this channel so it can be
// cancelled/cleaned up later.
func (c *Channel) RegisterConsumer(con *broker.Consumer) {
	c.mu.Lock()
	c.consumers[con.Tag] = con
	c.mu.Unlock()
}
