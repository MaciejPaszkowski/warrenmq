// Package broker implements the in-memory broker: exchanges, queues,
// bindings, routing and consumer state. Durable state is persisted via
// the storage package.
package broker

import (
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/storage"
)

// ErrNotFound is a generic not-found error surfaced to AMQP clients.
var ErrNotFound = errors.New("broker: not found")

// ErrAlreadyExists is returned when declaring an existing entity with
// incompatible parameters.
var ErrAlreadyExists = errors.New("broker: already exists")

// ErrPreconditionFailed maps to AMQP precondition-failed reply code 406.
var ErrPreconditionFailed = errors.New("broker: precondition failed")

// Exchange holds an AMQP exchange in memory.
type Exchange struct {
	Name       string
	Type       string
	Durable    bool
	AutoDelete bool
	Internal   bool
	Arguments  amqp.Table
	bindings   []*Binding
}

// Binding ties an exchange to a queue with a routing key.
type Binding struct {
	Exchange   string
	Queue      string
	RoutingKey string
	Arguments  amqp.Table
}

// Queue holds an AMQP queue in memory.
type Queue struct {
	Name       string
	Durable    bool
	Exclusive  bool
	AutoDelete bool
	Arguments  amqp.Table

	mu          sync.Mutex
	ready       []*storage.IndexRecord
	delivered   map[uint64]*storage.IndexRecord
	consumers   []*Consumer
	redelivered map[uint64]bool

	// transient holds bodies and properties for non-persistent messages.
	transient map[uint64]*transientRecord

	messageTTL  time.Duration
	expiresAt   time.Time
	maxPriority int
	dlx         string
	dlxArgs     amqp.Table

	lastActive time.Time
}

type transientRecord struct {
	props      *amqp.MessageProperties
	body       []byte
	exchange   string
	routingKey string
}

// Consumer represents a Basic.Consume registration.
type Consumer struct {
	Tag       string
	Queue     string
	Channel   Channel
	NoAck     bool
	Exclusive bool
}

// Channel is the per-connection channel the broker needs to deliver messages
// back through. It is implemented by the channel package via an interface to
// avoid an import cycle.
type Channel interface {
	Deliver(consumerTag string, deliveryTag uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error
	NextDeliveryTag() uint64
	AckConfirm(deliveryTag uint64)
}

// Broker holds all exchanges, queues and bindings.
type Broker struct {
	mu        sync.RWMutex
	log       *slog.Logger
	store     *storage.Store
	exchanges map[string]*Exchange
	queues    map[string]*Queue
	msgID     atomic.Uint64

	notifyQueueChange chan struct{}
}

// New creates a Broker with the provided storage backend.
func New(store *storage.Store, log *slog.Logger) *Broker {
	if log == nil {
		log = slog.Default()
	}
	return &Broker{
		log:               log,
		store:             store,
		exchanges:         make(map[string]*Exchange),
		queues:            make(map[string]*Queue),
		notifyQueueChange: make(chan struct{}, 1),
	}
}

// Recover rebuilds in-memory state from durable storage. Must be called
// before serving clients.
func (b *Broker) Recover() error {
	exchanges, err := b.store.LoadExchanges()
	if err != nil {
		return fmt.Errorf("load exchanges: %w", err)
	}
	for _, e := range exchanges {
		b.exchanges[e.Name] = &Exchange{
			Name: e.Name, Type: e.Type, Durable: e.Durable,
			AutoDelete: e.AutoDelete, Internal: e.Internal, Arguments: amqp.Table(e.Arguments),
		}
	}
	if _, ok := b.exchanges[""]; !ok {
		b.exchanges[""] = &Exchange{Name: "", Type: amqp.ExchangeDirect}
	}
	queues, err := b.store.LoadQueues()
	if err != nil {
		return fmt.Errorf("load queues: %w", err)
	}
	for _, q := range queues {
		bb := b.newQueue(q.Name, q.Durable, q.Exclusive, q.AutoDelete, amqp.Table(q.Arguments))
		b.queues[q.Name] = bb
		// auto-bind recovered queues to the default exchange
		if def, ok := b.exchanges[""]; ok {
			def.bindings = append(def.bindings, &Binding{
				Exchange: "", Queue: q.Name, RoutingKey: q.Name,
			})
		}
		idx, err := b.store.QueueIndex(q.Name)
		if err != nil {
			return fmt.Errorf("load queue index %s: %w", q.Name, err)
		}
		for _, r := range idx {
			if r.State == storage.IndexReady {
				bb.ready = append(bb.ready, r)
			} else if r.State == storage.IndexDelivered {
				// requeue messages that were in-flight at shutdown
				r.State = storage.IndexReady
				_ = b.store.SetIndexState(q.Name, r.Seq, storage.IndexReady, r.Deliveries)
				bb.ready = append(bb.ready, r)
			}
		}
	}
	bindings, err := b.store.LoadBindings()
	if err != nil {
		return fmt.Errorf("load bindings: %w", err)
	}
	for _, bd := range bindings {
		ex, ok := b.exchanges[bd.Exchange]
		if !ok {
			continue
		}
		ex.bindings = append(ex.bindings, &Binding{
			Exchange: bd.Exchange, Queue: bd.Queue,
			RoutingKey: bd.RoutingKey, Arguments: amqp.Table(bd.Arguments),
		})
	}
	return nil
}

// DeclareExchange declares an exchange, creating it if it does not exist.
func (b *Broker) DeclareExchange(name, etype string, passive, durable, autoDelete, internal bool, args amqp.Table) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if ex, ok := b.exchanges[name]; ok {
		if passive && ex.Type != etype {
			return ErrPreconditionFailed
		}
		return nil
	}
	if passive {
		return ErrNotFound
	}
	switch etype {
	case amqp.ExchangeDirect, amqp.ExchangeFanout, amqp.ExchangeTopic, amqp.ExchangeHeaders:
	default:
		return fmt.Errorf("invalid exchange type %q", etype)
	}
	ex := &Exchange{
		Name: name, Type: etype, Durable: durable,
		AutoDelete: autoDelete, Internal: internal, Arguments: args,
	}
	b.exchanges[name] = ex
	if durable {
		return b.store.SaveExchange(&storage.ExchangeRecord{
			Name: name, Type: etype, Durable: durable,
			AutoDelete: autoDelete, Internal: internal, Arguments: storage.Table(args),
		})
	}
	return nil
}

// DeleteExchange removes an exchange and its bindings.
func (b *Broker) DeleteExchange(name string, ifUnused bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ex, ok := b.exchanges[name]
	if !ok {
		return ErrNotFound
	}
	if ifUnused && len(ex.bindings) > 0 {
		return ErrPreconditionFailed
	}
	delete(b.exchanges, name)
	for _, bd := range ex.bindings {
		if q, ok := b.queues[bd.Queue]; ok {
			q.mu.Lock()
			// note: bindings stored on queue side are not tracked, only on exchange
			q.mu.Unlock()
		}
	}
	if ex.Durable {
		return b.store.DeleteExchange(name)
	}
	return nil
}

// BindQueue binds a queue to an exchange with a routing key.
func (b *Broker) BindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ex, ok := b.exchanges[exchange]
	if !ok {
		return ErrNotFound
	}
	if _, ok := b.queues[queue]; !ok {
		return ErrNotFound
	}
	for _, bd := range ex.bindings {
		if bd.Queue == queue && bd.RoutingKey == routingKey && equalArgs(bd.Arguments, args) {
			return nil
		}
	}
	bd := &Binding{
		Exchange: exchange, Queue: queue, RoutingKey: routingKey, Arguments: args,
	}
	ex.bindings = append(ex.bindings, bd)
	if q := b.queues[queue]; q.Durable {
		return b.store.SaveBinding(&storage.BindingRecord{
			Exchange: exchange, Queue: queue, RoutingKey: routingKey, Arguments: storage.Table(args),
		})
	}
	return nil
}

// UnbindQueue removes a binding.
func (b *Broker) UnbindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ex, ok := b.exchanges[exchange]
	if !ok {
		return ErrNotFound
	}
	for i, bd := range ex.bindings {
		if bd.Queue == queue && bd.RoutingKey == routingKey {
			ex.bindings = append(ex.bindings[:i], ex.bindings[i+1:]...)
			if q := b.queues[queue]; q.Durable {
				return b.store.DeleteBinding(exchange, queue, routingKey)
			}
			return nil
		}
	}
	return ErrNotFound
}

// DeclareQueue declares a queue.
func (b *Broker) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if q, ok := b.queues[name]; ok {
		if passive {
			return name, nil
		}
		if q.Durable != durable || q.Exclusive != exclusive || q.AutoDelete != autoDelete {
			return "", ErrPreconditionFailed
		}
		return name, nil
	}
	if passive {
		return "", ErrNotFound
	}
	if name == "" {
		name = generateName()
	}
	q := b.newQueue(name, durable, exclusive, autoDelete, args)
	b.queues[name] = q
	// auto-bind every queue to the default exchange (name "") with routing
	// key equal to the queue name, mirroring RabbitMQ behaviour.
	if def, ok := b.exchanges[""]; ok {
		def.bindings = append(def.bindings, &Binding{
			Exchange: "", Queue: name, RoutingKey: name,
		})
	}
	if durable {
		if err := b.store.SaveQueue(&storage.QueueRecord{
			Name: name, Durable: durable, Exclusive: exclusive,
			AutoDelete: autoDelete, Arguments: storage.Table(args),
		}); err != nil {
			delete(b.queues, name)
			return "", err
		}
	}
	return name, nil
}

// DeleteQueue removes a queue and its bindings.
func (b *Broker) DeleteQueue(name string, ifUnused, ifEmpty bool) (uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[name]
	if !ok {
		return 0, ErrNotFound
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if ifUnused && len(q.consumers) > 0 {
		return 0, ErrPreconditionFailed
	}
	if ifEmpty && len(q.ready) > 0 {
		return 0, ErrPreconditionFailed
	}
	count := uint32(len(q.ready))
	delete(b.queues, name)
	// remove bindings
	for _, ex := range b.exchanges {
		kept := ex.bindings[:0]
		for _, bd := range ex.bindings {
			if bd.Queue != name {
				kept = append(kept, bd)
			}
		}
		ex.bindings = kept
	}
	if q.Durable {
		_ = b.store.DeleteQueue(name)
	}
	return count, nil
}

// PurgeQueue removes all ready messages from a queue, returning count.
func (b *Broker) PurgeQueue(name string) (uint32, error) {
	b.mu.Lock()
	q, ok := b.queues[name]
	b.mu.Unlock()
	if !ok {
		return 0, ErrNotFound
	}
	q.mu.Lock()
	count := uint32(len(q.ready))
	q.ready = nil
	q.mu.Unlock()
	if q.Durable {
		c, err := b.store.PurgeQueue(name)
		if err != nil {
			return 0, err
		}
		return c, nil
	}
	return count, nil
}

// QueueStats returns message/consumer counts for a queue.
func (b *Broker) QueueStats(name string) (ready, consumers int, err error) {
	b.mu.RLock()
	q, ok := b.queues[name]
	b.mu.RUnlock()
	if !ok {
		return 0, 0, ErrNotFound
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.ready), len(q.consumers), nil
}

// AddConsumer registers a consumer on a queue.
func (b *Broker) AddConsumer(c *Consumer) error {
	b.mu.RLock()
	q, ok := b.queues[c.Queue]
	b.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.Exclusive && len(q.consumers) > 0 {
		return ErrPreconditionFailed
	}
	for _, existing := range q.consumers {
		if existing.Tag == c.Tag {
			return fmt.Errorf("consumer tag %q already in use", c.Tag)
		}
	}
	q.consumers = append(q.consumers, c)
	q.lastActive = time.Now()
	return nil
}

// RemoveConsumer removes a consumer from a queue.
func (b *Broker) RemoveConsumer(queue, tag string) {
	b.mu.RLock()
	q, ok := b.queues[queue]
	b.mu.RUnlock()
	if !ok {
		return
	}
	q.mu.Lock()
	for i, c := range q.consumers {
		if c.Tag == tag {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			break
		}
	}
	q.mu.Unlock()
}

// Publish routes a message to all matching queues.
func (b *Broker) Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) error {
	b.mu.RLock()
	ex, ok := b.exchanges[exchange]
	b.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	targets := b.route(ex, routingKey, props)
	if len(targets) == 0 {
		return nil
	}
	msgID := b.msgID.Add(1)
	for _, t := range targets {
		if err := b.enqueue(t, exchange, routingKey, props, body, msgID); err != nil {
			b.log.Error("enqueue failed", "queue", t, "err", err)
		}
	}
	return nil
}

func (b *Broker) route(ex *Exchange, routingKey string, props *amqp.MessageProperties) []string {
	seen := map[string]bool{}
	var out []string
	switch ex.Type {
	case amqp.ExchangeFanout:
		for _, bd := range ex.bindings {
			if !seen[bd.Queue] {
				seen[bd.Queue] = true
				out = append(out, bd.Queue)
			}
		}
	case amqp.ExchangeDirect:
		for _, bd := range ex.bindings {
			if bd.RoutingKey == routingKey && !seen[bd.Queue] {
				seen[bd.Queue] = true
				out = append(out, bd.Queue)
			}
		}
	case amqp.ExchangeTopic:
		for _, bd := range ex.bindings {
			if topicMatch(bd.RoutingKey, routingKey) && !seen[bd.Queue] {
				seen[bd.Queue] = true
				out = append(out, bd.Queue)
			}
		}
	case amqp.ExchangeHeaders:
		for _, bd := range ex.bindings {
			if headersMatch(bd.Arguments, props.Headers) && !seen[bd.Queue] {
				seen[bd.Queue] = true
				out = append(out, bd.Queue)
			}
		}
	}
	return out
}

func (b *Broker) enqueue(queueName, exchange, routingKey string, props *amqp.MessageProperties, body []byte, msgID uint64) error {
	q := b.queues[queueName]
	persistent := props != nil && props.DeliveryMode == amqp.DeliveryPersistent

	if persistent {
		m := &storage.MessageRecord{
			ID:              msgID,
			Body:            body,
			ContentType:      props.ContentType,
			ContentEncoding:  props.ContentEncoding,
			Headers:          storage.Table(props.Headers),
			DeliveryMode:     props.DeliveryMode,
			Priority:         props.Priority,
			CorrelationID:    props.CorrelationID,
			ReplyTo:          props.ReplyTo,
			Expiration:       props.Expiration,
			MessageID:        props.MessageID,
			Timestamp:        props.Timestamp,
			Type:             props.Type,
			UserID:           props.UserID,
			AppID:            props.AppID,
			Exchange:         exchange,
			RoutingKey:       routingKey,
			CreatedAt:        time.Now().UnixMilli(),
		}
		seq, err := b.store.NextSeq(queueName)
		if err != nil {
			return err
		}
		if err := b.store.SaveMessage(m, queueName, seq); err != nil {
			return err
		}
		q.mu.Lock()
		q.ready = append(q.ready, &storage.IndexRecord{
			MsgID: msgID, State: storage.IndexReady, Seq: seq, EnqueuedAt: time.Now().UnixMilli(),
		})
		q.mu.Unlock()
	} else {
		q.mu.Lock()
		if q.transient == nil {
			q.transient = make(map[uint64]*transientRecord)
		}
		q.transient[msgID] = &transientRecord{
			props: props, body: body, exchange: exchange, routingKey: routingKey,
		}
		q.ready = append(q.ready, &storage.IndexRecord{
			MsgID: msgID, State: storage.IndexReady, Seq: 0, EnqueuedAt: time.Now().UnixMilli(),
		})
		q.mu.Unlock()
	}
	b.notifyDispatch()
	return nil
}

// Dispatch tries to deliver ready messages to consumers on all queues.
// It is driven by a goroutine in server; this method performs one sweep.
func (b *Broker) Dispatch() {
	b.mu.RLock()
	queues := make([]*Queue, 0, len(b.queues))
	for _, q := range b.queues {
		queues = append(queues, q)
	}
	b.mu.RUnlock()
	for _, q := range queues {
		b.dispatchQueue(q)
	}
}

func (b *Broker) dispatchQueue(q *Queue) {
	q.mu.Lock()
	if len(q.consumers) == 0 || len(q.ready) == 0 {
		q.mu.Unlock()
		return
	}
	consumers := q.consumers
	ready := q.ready
	q.ready = nil
	q.mu.Unlock()

	idx := 0
	for i, rec := range ready {
		c := consumers[i%len(consumers)]
		if err := b.deliverToConsumer(q.Name, c, rec); err != nil {
			// put back to ready on failure
			q.mu.Lock()
			q.ready = append(q.ready, ready[i:]...)
			q.mu.Unlock()
			return
		}
		idx = i + 1
	}
	_ = idx
}

func (b *Broker) deliverToConsumer(queueName string, c *Consumer, rec *storage.IndexRecord) error {
	b.log.Debug("deliverToConsumer", "queue", queueName, "consumer", c.Tag, "seq", rec.Seq, "msgID", rec.MsgID)
	// Load message body
	var props *amqp.MessageProperties
	var body []byte
	var exchange, routingKey string
	if rec.Seq != 0 { // persistent
		msg, err := b.store.LoadMessage(rec.MsgID)
		if err != nil {
			return err
		}
		props = &amqp.MessageProperties{
			ContentType:     msg.ContentType,
			ContentEncoding: msg.ContentEncoding,
			Headers:         amqp.Table(msg.Headers),
			DeliveryMode:    msg.DeliveryMode,
			Priority:        msg.Priority,
			CorrelationID:   msg.CorrelationID,
			ReplyTo:         msg.ReplyTo,
			Expiration:      msg.Expiration,
			MessageID:       msg.MessageID,
			Timestamp:       msg.Timestamp,
			Type:            msg.Type,
			UserID:          msg.UserID,
			AppID:           msg.AppID,
		}
		body = msg.Body
		exchange = msg.Exchange
		routingKey = msg.RoutingKey
	} else {
		// transient message: body kept in-memory on the queue
		q := b.queues[queueName]
		if q == nil {
			return fmt.Errorf("queue %s vanished", queueName)
		}
		q.mu.Lock()
		t, ok := q.transient[rec.MsgID]
		q.mu.Unlock()
		if !ok {
			return fmt.Errorf("transient message %d not found", rec.MsgID)
		}
		props = t.props
		body = t.body
		exchange = t.exchange
		routingKey = t.routingKey
	}
	if c.NoAck {
		// auto-ack: remove from storage immediately
		if rec.Seq != 0 {
			_ = b.store.DeleteMessage(queueName, rec.Seq, rec.MsgID)
		} else {
			q := b.queues[queueName]
			if q != nil {
				q.mu.Lock()
				delete(q.transient, rec.MsgID)
				q.mu.Unlock()
			}
		}
		return c.Channel.Deliver(c.Tag, 0, false, exchange, routingKey, props, body)
	}
	deliveryTag := c.Channel.NextDeliveryTag()
	if err := c.Channel.Deliver(c.Tag, deliveryTag, false, exchange, routingKey, props, body); err != nil {
		return err
	}
	if rec.Seq != 0 {
		_ = b.store.SetIndexState(queueName, rec.Seq, storage.IndexDelivered, rec.Deliveries)
	}
	return nil
}

// Ack acknowledges a delivery. For persistent messages we delete them.
func (b *Broker) Ack(queue string, seq, msgID uint64) {
	if seq != 0 {
		_ = b.store.DeleteMessage(queue, seq, msgID)
	} else {
		b.mu.RLock()
		q := b.queues[queue]
		b.mu.RUnlock()
		if q != nil {
			q.mu.Lock()
			delete(q.transient, msgID)
			q.mu.Unlock()
		}
	}
}

// Nack requeues or dead-letters a message.
func (b *Broker) Nack(queue string, seq, msgID uint64, requeue bool) {
	if requeue {
		if seq != 0 {
			_ = b.store.SetIndexState(queue, seq, storage.IndexReady, 0)
		}
		b.notifyDispatch()
	} else {
		if seq != 0 {
			_ = b.store.DeleteMessage(queue, seq, msgID)
		} else {
			b.mu.RLock()
			q := b.queues[queue]
			b.mu.RUnlock()
			if q != nil {
				q.mu.Lock()
				delete(q.transient, msgID)
				q.mu.Unlock()
			}
		}
	}
}

// notifyDispatch triggers dispatch by the server loop.
func (b *Broker) notifyDispatch() {
	select {
	case b.notifyQueueChange <- struct{}{}:
	default:
	}
}

// Notify returns a channel that receives a signal when a new message is
// ready to dispatch.
func (b *Broker) Notify() <-chan struct{} { return b.notifyQueueChange }

// ListExchanges returns a snapshot of all exchanges.
func (b *Broker) ListExchanges() []Exchange {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]Exchange, 0, len(b.exchanges))
	for _, ex := range b.exchanges {
		out = append(out, *ex)
	}
	return out
}

// ListQueues returns a snapshot of all queues with basic stats.
func (b *Broker) ListQueues() []QueueInfo {
	b.mu.RLock()
	defer b.mu.RUnlock()
	out := make([]QueueInfo, 0, len(b.queues))
	for _, q := range b.queues {
		q.mu.Lock()
		out = append(out, QueueInfo{
			Name: q.Name, Ready: len(q.ready), Consumers: len(q.consumers),
			Durable: q.Durable, Exclusive: q.Exclusive, AutoDelete: q.AutoDelete,
		})
		q.mu.Unlock()
	}
	return out
}

// QueueInfo is a snapshot used by the management API.
type QueueInfo struct {
	Name       string
	Ready      int
	Consumers  int
	Durable    bool
	Exclusive  bool
	AutoDelete bool
}

// ---- helpers ----

func (b *Broker) newQueue(name string, durable, exclusive, autoDelete bool, args amqp.Table) *Queue {
	q := &Queue{
		Name: name, Durable: durable, Exclusive: exclusive, AutoDelete: autoDelete,
		Arguments: args, delivered: make(map[uint64]*storage.IndexRecord),
		redelivered: make(map[uint64]bool), lastActive: time.Now(),
	}
	if args != nil {
		if v, ok := args["x-message-ttl"]; ok {
			if ms, ok := toInt64(v); ok {
				q.messageTTL = time.Duration(ms) * time.Millisecond
			}
		}
		if v, ok := args["x-dead-letter-exchange"]; ok {
			if s, ok := v.(string); ok {
				q.dlx = s
			}
		}
		if v, ok := args["x-max-priority"]; ok {
			if n, ok := toInt(v); ok {
				q.maxPriority = n
			}
		}
	}
	return q
}

func equalArgs(a, b amqp.Table) bool {
	if len(a) != len(b) {
		return false
	}
	for k, v := range a {
		if fmt.Sprintf("%v", b[k]) != fmt.Sprintf("%v", v) {
			return false
		}
	}
	return true
}

func topicMatch(pattern, key string) bool {
	if pattern == key {
		return true
	}
	p := strings.Split(pattern, ".")
	k := strings.Split(key, ".")
	return matchTokens(p, k)
}

func matchTokens(p, k []string) bool {
	for len(p) > 0 {
		if p[0] == "#" {
			if len(p) == 1 {
				return true
			}
			for i := 0; i <= len(k); i++ {
				if matchTokens(p[1:], k[i:]) {
					return true
				}
			}
			return false
		}
		if len(k) == 0 {
			return false
		}
		if p[0] == "*" || p[0] == k[0] {
			return matchTokens(p[1:], k[1:])
		}
		return false
	}
	return len(k) == 0
}

func headersMatch(bindArgs, headers amqp.Table) bool {
	if len(bindArgs) == 0 {
		return true
	}
	match := "all"
	if v, ok := bindArgs["x-match"]; ok {
		if s, ok := v.(string); ok {
			match = s
		}
	}
	any := false
	for k, v := range bindArgs {
		if k == "x-match" {
			continue
		}
		hv, ok := headers[k]
		if !ok {
			if match == "all" {
				return false
			}
			continue
		}
		if fmt.Sprintf("%v", hv) != fmt.Sprintf("%v", v) {
			if match == "all" {
				return false
			}
			continue
		}
		any = true
	}
	return match == "all" || any
}

func toInt64(v interface{}) (int64, bool) {
	switch t := v.(type) {
	case int:
		return int64(t), true
	case int8:
		return int64(t), true
	case int16:
		return int64(t), true
	case int32:
		return int64(t), true
	case int64:
		return t, true
	case uint:
		return int64(t), true
	case uint8:
		return int64(t), true
	case uint16:
		return int64(t), true
	case uint32:
		return int64(t), true
	case uint64:
		return int64(t), true
	}
	return 0, false
}

func toInt(v interface{}) (int, bool) {
	n, ok := toInt64(v)
	return int(n), ok
}

var nameCounter atomic.Uint64

func generateName() string {
	return fmt.Sprintf("amq.gen-%d", nameCounter.Add(1))
}
