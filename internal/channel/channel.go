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
	id     uint16
	w      Writer
	broker *broker.Broker
	log    *slog.Logger

	mu           sync.Mutex
	nextDelivery uint64
	closed       atomic.Bool

	// unacked maps delivery-tag -> {queue, seq, msgID} for ack/nack handling.
	unacked map[uint64]*unackedRecord

	prefetchCount  uint16
	prefetchGlobal bool
	consumers      map[string]*broker.Consumer
	confirmMode    bool
	publishSeq     uint64
}

type unackedRecord struct {
	tag         uint64
	consumerTag string
	queue       string
	seq         uint64
	msgID       uint64
	deliveries  uint8
}

// New creates a channel.
func New(id uint16, w Writer, b *broker.Broker, log *slog.Logger) *Channel {
	return &Channel{
		id:        id,
		w:         w,
		broker:    b,
		log:       log,
		unacked:   make(map[uint64]*unackedRecord),
		consumers: make(map[string]*broker.Consumer),
	}
}

// ID returns the channel id.
func (c *Channel) ID() uint16 { return c.id }

// AckConfirm sends a publisher-confirm Basic.Ack back to the client with
// the given publish sequence number (only meaningful in confirm mode).
func (c *Channel) AckConfirm(deliveryTag uint64) {
	w := amqp.NewWriter()
	w.WriteUint64(deliveryTag)
	w.WriteUint8(0) // multiple = false
	_ = c.w.WriteMethod(c.id, amqp.ClassBasic, amqp.MBasicAck, w.Bytes())
}

// NackConfirm sends a negative publisher confirmation.
func (c *Channel) NackConfirm(deliveryTag uint64) {
	w := amqp.NewWriter()
	w.WriteUint64(deliveryTag)
	w.WriteUint8(0)
	_ = c.w.WriteMethod(c.id, amqp.ClassBasic, amqp.MBasicNack, w.Bytes())
}

// EnableConfirm enables publisher confirms for this channel.
func (c *Channel) EnableConfirm() {
	c.mu.Lock()
	c.confirmMode = true
	c.mu.Unlock()
}

// BeginPublish returns the next publisher sequence when confirms are enabled.
func (c *Channel) BeginPublish() (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.confirmMode {
		return 0, false
	}
	c.publishSeq++
	return c.publishSeq, true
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
	if props == nil {
		props = &amqp.MessageProperties{}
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

// CanAccept reports whether the channel has manual-ack delivery credit.
func (c *Channel) CanAccept(consumerTag string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasCreditLocked(consumerTag)
}

// ReserveUnacked atomically allocates a delivery tag and consumes QoS credit.
func (c *Channel) ReserveUnacked(consumerTag, queue string, seq, msgID uint64, deliveries uint8) (uint64, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.hasCreditLocked(consumerTag) {
		return 0, false
	}
	c.nextDelivery++
	tag := c.nextDelivery
	c.unacked[tag] = &unackedRecord{tag: tag, consumerTag: consumerTag, queue: queue, seq: seq, msgID: msgID, deliveries: deliveries}
	return tag, true
}

// ReleaseUnacked rolls back a delivery reservation.
func (c *Channel) ReleaseUnacked(deliveryTag uint64) {
	c.mu.Lock()
	delete(c.unacked, deliveryTag)
	c.mu.Unlock()
}

// SetQoS stores the channel-wide prefetch limit.
func (c *Channel) SetQoS(prefetchCount uint16, global bool) {
	c.mu.Lock()
	c.prefetchCount = prefetchCount
	c.prefetchGlobal = global
	c.mu.Unlock()
}

func (c *Channel) hasCreditLocked(consumerTag string) bool {
	if c.prefetchCount == 0 {
		return true
	}
	if c.prefetchGlobal {
		return len(c.unacked) < int(c.prefetchCount)
	}
	count := 0
	for _, record := range c.unacked {
		if record.consumerTag == consumerTag {
			count++
		}
	}
	return count < int(c.prefetchCount)
}

// Ack handles a Basic.Ack from the consumer (confirming a delivery).
func (c *Channel) Ack(deliveryTag uint64, multiple bool) error {
	c.mu.Lock()
	var records []*unackedRecord
	if multiple {
		var keys []uint64
		for k := range c.unacked {
			if deliveryTag == 0 || k <= deliveryTag {
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			r := c.unacked[k]
			delete(c.unacked, k)
			records = append(records, r)
		}
	} else if r, ok := c.unacked[deliveryTag]; ok {
		delete(c.unacked, deliveryTag)
		records = append(records, r)
	}
	c.mu.Unlock()
	if !multiple && len(records) == 0 {
		return fmt.Errorf("unknown delivery tag %d", deliveryTag)
	}
	for _, r := range records {
		if err := c.broker.Ack(r.queue, r.seq, r.msgID); err != nil {
			c.restoreUnacked(r)
			return err
		}
	}
	return nil
}

// Nack handles a Basic.Nack from the consumer.
func (c *Channel) Nack(deliveryTag uint64, multiple, requeue bool) error {
	c.mu.Lock()
	var records []*unackedRecord
	if multiple {
		var keys []uint64
		for k := range c.unacked {
			if deliveryTag == 0 || k <= deliveryTag {
				keys = append(keys, k)
			}
		}
		for _, k := range keys {
			r := c.unacked[k]
			delete(c.unacked, k)
			records = append(records, r)
		}
	} else if r, ok := c.unacked[deliveryTag]; ok {
		delete(c.unacked, deliveryTag)
		records = append(records, r)
	}
	c.mu.Unlock()
	if !multiple && len(records) == 0 {
		return fmt.Errorf("unknown delivery tag %d", deliveryTag)
	}
	for _, r := range records {
		if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, requeue); err != nil {
			c.restoreUnacked(r)
			return err
		}
	}
	return nil
}

// Reject handles a Basic.Reject (single delivery).
func (c *Channel) Reject(deliveryTag uint64, requeue bool) error {
	c.mu.Lock()
	r, ok := c.unacked[deliveryTag]
	if !ok {
		c.mu.Unlock()
		return fmt.Errorf("unknown delivery tag %d", deliveryTag)
	}
	delete(c.unacked, deliveryTag)
	c.mu.Unlock()
	if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, requeue); err != nil {
		c.restoreUnacked(r)
		return err
	}
	return nil
}

func (c *Channel) restoreUnacked(record *unackedRecord) {
	c.mu.Lock()
	c.unacked[record.tag] = record
	c.mu.Unlock()
}

// Close cleans up consumers and unacked messages.
func (c *Channel) Close() {
	c.closed.Store(true)
	c.mu.Lock()
	var records []*unackedRecord
	consumers := c.consumers
	c.consumers = make(map[string]*broker.Consumer)
	for _, r := range c.unacked {
		records = append(records, r)
	}
	c.unacked = make(map[uint64]*unackedRecord)
	c.mu.Unlock()
	for tag, con := range consumers {
		if con != nil {
			c.broker.RemoveConsumer(con.Queue, tag)
		}
	}
	for _, r := range records {
		if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, true); err != nil && c.log != nil {
			c.log.Error("requeue on channel close failed", "queue", r.queue, "seq", r.seq, "err", err)
		}
	}
}

// Recover requeues all outstanding deliveries on this channel.
func (c *Channel) Recover(requeue bool) error {
	c.mu.Lock()
	records := make([]*unackedRecord, 0, len(c.unacked))
	for _, record := range c.unacked {
		records = append(records, record)
	}
	if requeue {
		c.unacked = make(map[uint64]*unackedRecord)
	}
	c.mu.Unlock()
	if !requeue {
		for _, record := range records {
			nextAttempt := record.deliveries + 1
			if err := c.broker.Redeliver(record.queue, record.consumerTag, record.tag, record.seq, record.msgID, nextAttempt); err != nil {
				return err
			}
			record.deliveries = nextAttempt
		}
		return nil
	}
	for i, record := range records {
		if err := c.broker.Nack(record.queue, record.seq, record.msgID, record.deliveries, true); err != nil {
			c.mu.Lock()
			for _, pending := range records[i:] {
				c.unacked[pending.tag] = pending
			}
			c.mu.Unlock()
			return err
		}
	}
	return nil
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
