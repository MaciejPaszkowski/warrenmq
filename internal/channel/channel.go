// Package channel implements a single AMQP channel: it tracks delivery
// tags, dispatches inbound methods to the broker and writes outbound
// methods/content frames to the connection writer.
package channel

import (
	"errors"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"sync"
	"sync/atomic"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/broker"
)

// Writer is the interface used by a channel to push frames back to the client.
type Writer interface {
	WriteFrame(f *amqp.Frame) error
	WriteMethod(channel uint16, classID, methodID uint16, args []byte) error
	WriteContent(channel uint16, classID, methodID uint16, args []byte, props *amqp.MessageProperties, body []byte) error
	FrameMax() uint32
}

// BrokerAccess is the minimal broker interface needed by a channel.
type BrokerAccess interface {
	Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) (int, error)
	RecordConfirm(exchange, routingKey string, props *amqp.MessageProperties)
	Ack(queue string, seq, msgID uint64) error
	Nack(queue string, seq, msgID uint64, deliveries uint32, requeue bool) error
	Redeliver(queueName, consumerTag string, deliveryTag, seq, msgID uint64, deliveries uint32) error
	RemoveConsumer(queue, tag string)
}

// ProtocolError describes an AMQP channel exception raised while assembling
// or publishing content.
type ProtocolError struct {
	Code     uint16
	Message  string
	ClassID  uint16
	MethodID uint16
}

func (e *ProtocolError) Error() string { return e.Message }

type AssemblyState uint8

const (
	AssemblerStateIdle AssemblyState = iota
	AssemblerStateHeaderExpected
	AssemblerStateBodyAccumulating
)

type ContentAssembler struct {
	State        AssemblyState
	Publish      *amqp.BasicPublish
	Props        *amqp.MessageProperties
	DeclaredSize uint64
	Body         []byte
}

type ChannelState uint8

const (
	ChannelStateAbsent ChannelState = iota
	ChannelStateOpen
	ChannelStateClosing
)

// Channel is an AMQP channel scoped to a connection.
type Channel struct {
	id     uint16
	w      Writer
	broker BrokerAccess
	log    *slog.Logger
	state  ChannelState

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
	assembler      ContentAssembler
}

type unackedRecord struct {
	tag         uint64
	consumerTag string
	queue       string
	seq         uint64
	msgID       uint64
	deliveries  uint32
}

// New creates a channel.
func New(id uint16, w Writer, b BrokerAccess, log *slog.Logger) *Channel {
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

// Deliver sends a Basic.Deliver followed by content header + body frames atomically.
func (c *Channel) Deliver(consumerTag string, deliveryTag uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error {
	if c.closed.Load() {
		return fmt.Errorf("channel closed")
	}
	if props == nil {
		props = &amqp.MessageProperties{}
	}
	args := amqp.EncodeBasicDeliver(consumerTag, deliveryTag, redelivered, exchange, routingKey)
	return c.w.WriteContent(c.id, amqp.ClassBasic, amqp.MBasicDeliver, args, props, body)
}

// CanAccept reports whether the channel has manual-ack delivery credit.
func (c *Channel) CanAccept(consumerTag string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.hasCreditLocked(consumerTag)
}

// ReserveUnacked atomically allocates a delivery tag and consumes QoS credit.
func (c *Channel) ReserveUnacked(consumerTag, queue string, seq, msgID uint64, deliveries uint32) (uint64, bool) {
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

// ReserveGetUnacked allocates a delivery tag for Basic.Get. QoS prefetch does
// not limit synchronous Basic.Get requests.
func (c *Channel) ReserveGetUnacked(queue string, seq, msgID uint64, deliveries uint32) uint64 {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.nextDelivery++
	tag := c.nextDelivery
	c.unacked[tag] = &unackedRecord{tag: tag, queue: queue, seq: seq, msgID: msgID, deliveries: deliveries}
	return tag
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
	records := c.matchingUnackedLocked(deliveryTag, multiple)
	c.mu.Unlock()
	if len(records) == 0 && (!multiple || deliveryTag != 0) {
		return fmt.Errorf("unknown delivery tag %d", deliveryTag)
	}
	for _, r := range records {
		if err := c.broker.Ack(r.queue, r.seq, r.msgID); err != nil {
			return err
		}
		c.removeUnacked(r)
	}
	return nil
}

// Nack handles a Basic.Nack from the consumer.
func (c *Channel) Nack(deliveryTag uint64, multiple, requeue bool) error {
	c.mu.Lock()
	records := c.matchingUnackedLocked(deliveryTag, multiple)
	c.mu.Unlock()
	if len(records) == 0 && (!multiple || deliveryTag != 0) {
		return fmt.Errorf("unknown delivery tag %d", deliveryTag)
	}
	for _, r := range records {
		if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, requeue); err != nil {
			return err
		}
		c.removeUnacked(r)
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
	c.mu.Unlock()
	if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, requeue); err != nil {
		return err
	}
	c.removeUnacked(r)
	return nil
}

func (c *Channel) matchingUnackedLocked(deliveryTag uint64, multiple bool) []*unackedRecord {
	if !multiple {
		if record := c.unacked[deliveryTag]; record != nil {
			return []*unackedRecord{record}
		}
		return nil
	}
	keys := make([]uint64, 0, len(c.unacked))
	for tag := range c.unacked {
		if deliveryTag == 0 || tag <= deliveryTag {
			keys = append(keys, tag)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	records := make([]*unackedRecord, 0, len(keys))
	for _, tag := range keys {
		records = append(records, c.unacked[tag])
	}
	return records
}

func (c *Channel) removeUnacked(record *unackedRecord) {
	c.mu.Lock()
	if c.unacked[record.tag] == record {
		delete(c.unacked, record.tag)
	}
	c.mu.Unlock()
}

// Close cleans up consumers and unacked messages.
func (c *Channel) Close() {
	c.closed.Store(true)
	c.mu.Lock()
	var records []*unackedRecord
	consumers := c.consumers
	c.consumers = make(map[string]*broker.Consumer)
	records = c.matchingUnackedLocked(0, true)
	c.mu.Unlock()
	for tag, con := range consumers {
		if con != nil {
			c.broker.RemoveConsumer(con.Queue, tag)
		}
	}
	for _, r := range records {
		if err := c.broker.Nack(r.queue, r.seq, r.msgID, r.deliveries, true); err != nil {
			if c.log != nil {
				c.log.Error("requeue on channel close failed", "queue", r.queue, "seq", r.seq, "err", err)
			}
			continue
		}
		c.removeUnacked(r)
	}
}

// Recover requeues all outstanding deliveries on this channel.
func (c *Channel) Recover(requeue bool) error {
	c.mu.Lock()
	records := c.matchingUnackedLocked(0, true)
	c.mu.Unlock()
	if !requeue {
		for _, record := range records {
			nextAttempt := record.deliveries
			if nextAttempt < math.MaxUint32 {
				nextAttempt++
			}
			if err := c.broker.Redeliver(record.queue, record.consumerTag, record.tag, record.seq, record.msgID, nextAttempt); err != nil {
				if errors.Is(err, broker.ErrDeliveryLimitReached) {
					c.removeUnacked(record)
					continue
				}
				return err
			}
			record.deliveries = nextAttempt
		}
		return nil
	}
	for _, record := range records {
		if err := c.broker.Nack(record.queue, record.seq, record.msgID, record.deliveries, true); err != nil {
			return err
		}
		c.removeUnacked(record)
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

// State returns the current channel state.
func (c *Channel) State() ChannelState {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.state
}

// SetState sets the channel state.
func (c *Channel) SetState(s ChannelState) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.state = s
}

// ProcessFrame processes an incoming frame for this channel using the per-channel content assembler.
// Returns a decoded Method if a complete non-publish method was received, or nil if frame was consumed or error occurred.
func (c *Channel) ProcessFrame(f *amqp.Frame, b BrokerAccess, maxMsgSize uint32) (amqp.Method, error) {
	c.mu.Lock()
	defer c.mu.Unlock()

	switch f.Type {
	case amqp.FrameMethod:
		if c.assembler.State != AssemblerStateIdle {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("unexpected method frame while content assembly in progress")
		}
		m, err := amqp.DecodeMethod(f.Payload)
		if err != nil {
			return nil, err
		}
		if _, isOpen := m.(*amqp.ChannelOpen); isOpen {
			if c.state == ChannelStateOpen {
				return nil, fmt.Errorf("channel already open")
			}
			c.state = ChannelStateOpen
			return m, nil
		}
		if _, isClose := m.(*amqp.ChannelClose); isClose {
			return m, nil
		}
		if _, isCloseOk := m.(*amqp.ChannelCloseOk); isCloseOk {
			return m, nil
		}
		if c.state != ChannelStateOpen {
			return nil, fmt.Errorf("command invalid on closed channel")
		}
		if pub, ok := m.(*amqp.BasicPublish); ok {
			if pub.Immediate {
				return nil, &ProtocolError{
					Code: amqp.ReplyNotImplemented, Message: "immediate publishing is not supported",
					ClassID: pub.ClassID(), MethodID: pub.MethodID(),
				}
			}
			c.assembler.State = AssemblerStateHeaderExpected
			c.assembler.Publish = pub
			if c.confirmMode {
				c.publishSeq++
			}
			return nil, nil
		}
		return m, nil

	case amqp.FrameHeader:
		if c.state != ChannelStateOpen {
			return nil, fmt.Errorf("command invalid on closed channel")
		}
		if c.assembler.State != AssemblerStateHeaderExpected {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("unexpected content header frame")
		}
		classID, bodySize, props, err := amqp.DecodeHeader(f.Payload)
		if err != nil {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("invalid content header: %w", err)
		}
		if classID != amqp.ClassBasic {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("content header class ID %d mismatch (expected %d)", classID, amqp.ClassBasic)
		}
		if maxMsgSize > 0 && bodySize > uint64(maxMsgSize) {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("declared body size %d exceeds max_message_size %d", bodySize, maxMsgSize)
		}
		c.assembler.Props = props
		c.assembler.DeclaredSize = bodySize
		if bodySize == 0 {
			pub := c.assembler.Publish
			c.assembler.State = AssemblerStateIdle
			return nil, c.publishMessageLocked(pub, props, nil, b)
		}
		c.assembler.State = AssemblerStateBodyAccumulating
		c.assembler.Body = make([]byte, 0, bodySize)
		return nil, nil

	case amqp.FrameBody:
		if c.state != ChannelStateOpen {
			return nil, fmt.Errorf("command invalid on closed channel")
		}
		if c.assembler.State != AssemblerStateBodyAccumulating {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("unexpected content body frame")
		}
		c.assembler.Body = append(c.assembler.Body, f.Payload...)
		if uint64(len(c.assembler.Body)) > c.assembler.DeclaredSize {
			c.assembler.State = AssemblerStateIdle
			return nil, fmt.Errorf("content body size %d exceeds declared size %d", len(c.assembler.Body), c.assembler.DeclaredSize)
		}
		if uint64(len(c.assembler.Body)) == c.assembler.DeclaredSize {
			pub := c.assembler.Publish
			props := c.assembler.Props
			body := c.assembler.Body
			c.assembler.State = AssemblerStateIdle
			return nil, c.publishMessageLocked(pub, props, body, b)
		}
		return nil, nil

	default:
		return nil, fmt.Errorf("unhandled frame type %d", f.Type)
	}
}

func (c *Channel) publishMessageLocked(p *amqp.BasicPublish, props *amqp.MessageProperties, body []byte, b BrokerAccess) error {
	confirms := c.confirmMode
	publishSeq := c.publishSeq
	routes, err := b.Publish(p.Exchange, p.RoutingKey, props, body)
	if err != nil {
		if errors.Is(err, broker.ErrNotFound) || errors.Is(err, broker.ErrPreconditionFailed) || errors.Is(err, broker.ErrAccessRefused) {
			code := uint16(amqp.ReplyNotFound)
			switch {
			case errors.Is(err, broker.ErrPreconditionFailed):
				code = amqp.ReplyPreconditionFailed
			case errors.Is(err, broker.ErrAccessRefused):
				code = amqp.ReplyAccessRefused
			}
			return &ProtocolError{
				Code: code, Message: err.Error(),
				ClassID: p.ClassID(), MethodID: p.MethodID(),
			}
		}
		if confirms {
			c.NackConfirm(publishSeq)
			return nil
		}
		return fmt.Errorf("publish failed: %w", err)
	}
	if routes == 0 && p.Mandatory {
		args := amqp.EncodeBasicReturn(amqp.ReplyNoRoute, "NO_ROUTE", p.Exchange, p.RoutingKey)
		if err := c.w.WriteContent(c.id, amqp.ClassBasic, amqp.MBasicReturn, args, props, body); err != nil {
			return err
		}
	}
	if confirms {
		c.AckConfirm(publishSeq)
		b.RecordConfirm(p.Exchange, p.RoutingKey, props)
	}
	return nil
}
