// Package broker implements the in-memory broker: exchanges, queues,
// bindings, routing and consumer state. Durable state is persisted via
// the storage package.
package broker

import (
	"crypto/rand"
	"encoding/base64"
	"errors"
	"fmt"
	"log/slog"
	"math"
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

// ErrAccessRefused maps to AMQP access-refused reply code 403.
var ErrAccessRefused = errors.New("broker: access refused")

// ErrResourceLocked is returned when a different connection accesses an
// exclusive queue.
var ErrResourceLocked = errors.New("broker: resource locked")

// ErrDeliveryLimitReached indicates that a recover/redelivery request moved
// the message to its dead-letter destination instead of delivering it again.
var ErrDeliveryLimitReached = errors.New("broker: delivery limit reached")

// ErrQueueFull indicates that a queue configured with reject-publish overflow
// cannot accept another message.
var ErrQueueFull = errors.New("broker: queue full")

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
	Owner      string

	mu           sync.Mutex
	ready        []*storage.IndexRecord
	delivered    map[uint64]*storage.IndexRecord
	deliveredAt  map[uint64]time.Time
	consumers    []*Consumer
	redelivered  map[uint64]bool
	nextConsumer int
	reserved     uint32

	// transient holds bodies and properties for non-persistent messages.
	transient map[uint64]*transientRecord

	dlx           string
	dlxSet        bool
	dlxRoutingKey string
	deliveryLimit uint32
	maxLength     uint32
	overflow      string

	lastActive         time.Time
	hadConsumer        bool
	deadLetterFailures uint8
	deadLetterRetryAt  time.Time
}

type transientRecord struct {
	props      *amqp.MessageProperties
	body       []byte
	exchange   string
	routingKey string
}

// GetDelivery is a message reserved by Basic.Get. The reservation remains in
// the delivered state until it is acknowledged or rolled back.
type GetDelivery struct {
	Queue        string
	Seq          uint64
	MsgID        uint64
	Deliveries   uint32
	Redelivered  bool
	Exchange     string
	RoutingKey   string
	Properties   *amqp.MessageProperties
	Body         []byte
	MessageCount uint32
}

// Consumer represents a Basic.Consume registration.
type Consumer struct {
	Tag       string
	Queue     string
	Channel   Channel
	NoAck     bool
	Exclusive bool
	SessionID string
}

// Channel is the per-connection channel the broker needs to deliver messages
// back through. It is implemented by the channel package via an interface to
// avoid an import cycle.
type Channel interface {
	Deliver(consumerTag string, deliveryTag uint64, redelivered bool, exchange, routingKey string, props *amqp.MessageProperties, body []byte) error
	CanAccept(consumerTag string) bool
	ReserveUnacked(consumerTag, queue string, seq, msgID uint64, deliveries uint32) (uint64, bool)
	ReleaseUnacked(deliveryTag uint64)
	AckConfirm(deliveryTag uint64)
	NackConfirm(deliveryTag uint64)
}

// Broker holds all exchanges, queues and bindings.
type Broker struct {
	mu              sync.RWMutex
	log             *slog.Logger
	store           *storage.Store
	exchanges       map[string]*Exchange
	queues          map[string]*Queue
	msgID           atomic.Uint64
	startedAt       time.Time
	metricsMu       sync.Mutex
	metrics         map[string]*QueueMetrics
	authFailures    uint64
	storageFailures uint64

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
		startedAt:         time.Now(),
		metrics:           make(map[string]*QueueMetrics),
		notifyQueueChange: make(chan struct{}, 1),
	}
}

// Recover rebuilds in-memory state from durable storage. Must be called
// before serving clients.
func (b *Broker) Recover() error {
	exchanges, err := b.store.LoadExchanges()
	if err != nil {
		b.recordStorageFailure(err)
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
		b.recordStorageFailure(err)
		return fmt.Errorf("load queues: %w", err)
	}
	for _, q := range queues {
		if q.Exclusive {
			if err := b.store.DeleteQueue(q.Name); err != nil {
				return fmt.Errorf("remove recovered exclusive queue %s: %w", q.Name, err)
			}
			continue
		}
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
			b.recordStorageFailure(err)
			return fmt.Errorf("load queue index %s: %w", q.Name, err)
		}
		for _, r := range idx {
			if r.State == storage.IndexReady {
				bb.ready = append(bb.ready, r)
			} else if r.State == storage.IndexDelivered {
				// requeue messages that were in-flight at shutdown
				r.State = storage.IndexReady
				if err := b.store.SetIndexState(q.Name, r.Seq, storage.IndexReady, r.Deliveries); err != nil {
					b.recordStorageFailure(err)
					return fmt.Errorf("requeue recovered message %s/%d: %w", q.Name, r.Seq, err)
				}
				bb.ready = append(bb.ready, r)
			}
		}
	}
	bindings, err := b.store.LoadBindings()
	if err != nil {
		b.recordStorageFailure(err)
		return fmt.Errorf("load bindings: %w", err)
	}
	for _, bd := range bindings {
		ex, ok := b.exchanges[bd.Exchange]
		if !ok || b.queues[bd.Queue] == nil {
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
	if !passive && autoDelete {
		return fmt.Errorf("%w: auto-delete exchanges are not supported", ErrPreconditionFailed)
	}
	if !passive && len(args) > 0 {
		if _, err := amqp.EncodeTableStrict(args); err != nil {
			return fmt.Errorf("%w: invalid exchange arguments: %v", ErrPreconditionFailed, err)
		}
		return fmt.Errorf("%w: exchange arguments are not supported", ErrPreconditionFailed)
	}
	if ex, ok := b.exchanges[name]; ok {
		if passive {
			return nil
		}
		if ex.Type != etype || ex.Durable != durable || ex.AutoDelete != autoDelete || ex.Internal != internal || !equalArgs(ex.Arguments, args) {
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
	if durable {
		err := b.store.SaveExchange(&storage.ExchangeRecord{
			Name: name, Type: etype, Durable: durable,
			AutoDelete: autoDelete, Internal: internal, Arguments: storage.Table(args),
		})
		if err != nil {
			return b.recordStorageFailure(err)
		}
	}
	b.exchanges[name] = ex
	return nil
}

// DeleteExchange removes an exchange and its bindings.
func (b *Broker) DeleteExchange(name string, ifUnused bool) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if name == "" {
		return ErrPreconditionFailed
	}
	ex, ok := b.exchanges[name]
	if !ok {
		return ErrNotFound
	}
	if ifUnused && len(ex.bindings) > 0 {
		return ErrPreconditionFailed
	}
	if ex.Durable {
		if err := b.store.DeleteExchange(name); err != nil {
			return b.recordStorageFailure(err)
		}
	}
	delete(b.exchanges, name)
	return nil
}

// BindQueue binds a queue to an exchange with a routing key.
func (b *Broker) BindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	return b.BindQueueFor("", queue, exchange, routingKey, args)
}

// BindQueueFor binds a queue after enforcing exclusive ownership.
func (b *Broker) BindQueueFor(sessionID, queue, exchange, routingKey string, args amqp.Table) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ex, ok := b.exchanges[exchange]
	if !ok {
		return ErrNotFound
	}
	q, ok := b.queues[queue]
	if !ok {
		return ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return err
	}
	for _, bd := range ex.bindings {
		if bd.Queue == queue && bd.RoutingKey == routingKey && equalArgs(bd.Arguments, args) {
			return nil
		}
	}
	bd := &Binding{
		Exchange: exchange, Queue: queue, RoutingKey: routingKey, Arguments: args,
	}
	if ex.Durable && q.Durable {
		err := b.store.SaveBinding(&storage.BindingRecord{
			Exchange: exchange, Queue: queue, RoutingKey: routingKey, Arguments: storage.Table(args),
		})
		if err != nil {
			return b.recordStorageFailure(err)
		}
	}
	ex.bindings = append(ex.bindings, bd)
	return nil
}

// UnbindQueue removes a binding.
func (b *Broker) UnbindQueue(queue, exchange, routingKey string, args amqp.Table) error {
	return b.UnbindQueueFor("", queue, exchange, routingKey, args)
}

// UnbindQueueFor removes a binding after enforcing exclusive ownership.
func (b *Broker) UnbindQueueFor(sessionID, queue, exchange, routingKey string, args amqp.Table) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	ex, ok := b.exchanges[exchange]
	if !ok {
		return ErrNotFound
	}
	q, ok := b.queues[queue]
	if !ok {
		return ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return err
	}
	for i, bd := range ex.bindings {
		if bd.Queue == queue && bd.RoutingKey == routingKey && equalArgs(bd.Arguments, args) {
			if ex.Durable && q.Durable {
				if err := b.store.DeleteBinding(exchange, queue, routingKey, storage.Table(args)); err != nil {
					return b.recordStorageFailure(err)
				}
			}
			ex.bindings = append(ex.bindings[:i], ex.bindings[i+1:]...)
			return nil
		}
	}
	return ErrNotFound
}

// DeclareQueue declares a queue.
func (b *Broker) DeclareQueue(name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error) {
	return b.DeclareQueueFor("", name, passive, durable, exclusive, autoDelete, args)
}

// DeclareQueueFor declares a queue owned by sessionID when it is exclusive.
func (b *Broker) DeclareQueueFor(sessionID, name string, passive, durable, exclusive, autoDelete bool, args amqp.Table) (string, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	if err := validateQueueArgs(args); err != nil {
		return "", err
	}
	if q, ok := b.queues[name]; ok {
		if err := checkQueueOwner(q, sessionID); err != nil {
			return "", err
		}
		if passive {
			return name, nil
		}
		if q.Durable != durable || q.Exclusive != exclusive || q.AutoDelete != autoDelete || !equalArgs(q.Arguments, args) {
			return "", ErrPreconditionFailed
		}
		return name, nil
	}
	if passive {
		return "", ErrNotFound
	}
	if name == "" {
		var err error
		name, err = generateName()
		if err != nil {
			return "", err
		}
	}
	q := b.newQueue(name, durable, exclusive, autoDelete, args)
	if exclusive {
		q.Owner = sessionID
	}
	if durable {
		if err := b.store.SaveQueue(&storage.QueueRecord{
			Name: name, Durable: durable, Exclusive: exclusive,
			AutoDelete: autoDelete, Arguments: storage.Table(args),
		}); err != nil {
			b.recordStorageFailure(err)
			return "", err
		}
	}
	b.queues[name] = q
	// Auto-bind every queue to the default exchange after durable state commits.
	if def, ok := b.exchanges[""]; ok {
		def.bindings = append(def.bindings, &Binding{Exchange: "", Queue: name, RoutingKey: name})
	}
	return name, nil
}

// DeleteQueue removes a queue and its bindings.
func (b *Broker) DeleteQueue(name string, ifUnused, ifEmpty bool) (uint32, error) {
	return b.DeleteQueueFor("", name, ifUnused, ifEmpty)
}

// DeleteQueueFor deletes a queue after enforcing exclusive ownership.
func (b *Broker) DeleteQueueFor(sessionID, name string, ifUnused, ifEmpty bool) (uint32, error) {
	return b.deleteQueue(sessionID, name, ifUnused, ifEmpty, true)
}

func (b *Broker) deleteQueue(sessionID, name string, ifUnused, ifEmpty, enforceOwner bool) (uint32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	q, ok := b.queues[name]
	if !ok {
		return 0, ErrNotFound
	}
	if enforceOwner {
		if err := checkQueueOwner(q, sessionID); err != nil {
			return 0, err
		}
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
	if q.Durable {
		if err := b.store.DeleteQueue(name); err != nil {
			return 0, b.recordStorageFailure(err)
		}
	}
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
	return count, nil
}

// PurgeQueue removes all ready messages from a queue, returning count.
func (b *Broker) PurgeQueue(name string) (uint32, error) {
	return b.PurgeQueueFor("", name)
}

// PurgeQueueFor purges a queue after enforcing exclusive ownership.
func (b *Broker) PurgeQueueFor(sessionID, name string) (uint32, error) {
	b.mu.Lock()
	q, ok := b.queues[name]
	b.mu.Unlock()
	if !ok {
		return 0, ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return 0, err
	}
	q.mu.Lock()
	count := uint32(len(q.ready))
	if q.Durable {
		c, err := b.store.PurgeQueue(name)
		if err != nil {
			q.mu.Unlock()
			return 0, b.recordStorageFailure(err)
		}
		_ = c
	}
	for _, rec := range q.ready {
		if rec.Seq == 0 {
			delete(q.transient, rec.MsgID)
		}
	}
	q.ready = nil
	q.mu.Unlock()
	return count, nil
}

// QueueStats returns message/consumer counts for a queue.
func (b *Broker) QueueStats(name string) (ready, consumers int, err error) {
	return b.QueueStatsFor("", name)
}

// QueueStatsFor returns queue counts after enforcing exclusive ownership.
func (b *Broker) QueueStatsFor(sessionID, name string) (ready, consumers int, err error) {
	b.mu.RLock()
	q, ok := b.queues[name]
	b.mu.RUnlock()
	if !ok {
		return 0, 0, ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return 0, 0, err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	return len(q.ready), len(q.consumers), nil
}

// AddConsumer registers a consumer on a queue.
func (b *Broker) AddConsumer(c *Consumer) error {
	return b.AddConsumerFor(c.SessionID, c)
}

// AddConsumerFor registers a consumer after enforcing queue ownership.
func (b *Broker) AddConsumerFor(sessionID string, c *Consumer) error {
	b.mu.RLock()
	q, ok := b.queues[c.Queue]
	b.mu.RUnlock()
	if !ok {
		return ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return err
	}
	q.mu.Lock()
	defer q.mu.Unlock()
	if c.Exclusive && len(q.consumers) > 0 {
		return ErrPreconditionFailed
	}
	for _, existing := range q.consumers {
		if existing.Exclusive {
			return ErrPreconditionFailed
		}
		if existing.Tag == c.Tag {
			return fmt.Errorf("consumer tag %q already in use", c.Tag)
		}
	}
	c.SessionID = sessionID
	q.consumers = append(q.consumers, c)
	q.hadConsumer = true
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
	removed := false
	for i, c := range q.consumers {
		if c.Tag == tag {
			q.consumers = append(q.consumers[:i], q.consumers[i+1:]...)
			removed = true
			break
		}
	}
	shouldDelete := removed && q.AutoDelete && q.hadConsumer && len(q.consumers) == 0
	q.mu.Unlock()
	if shouldDelete {
		if _, err := b.deleteQueue("", queue, false, false, false); err != nil && !errors.Is(err, ErrNotFound) {
			b.log.Error("auto-delete queue failed", "queue", queue, "err", err)
		}
	}
}

// Publish routes a message to all matching queues and returns the number of
// queues that accepted it.
func (b *Broker) Publish(exchange, routingKey string, props *amqp.MessageProperties, body []byte) (int, error) {
	if props != nil {
		if _, err := amqp.EncodeTableStrict(props.Headers); err != nil {
			return 0, fmt.Errorf("%w: invalid message headers: %v", ErrPreconditionFailed, err)
		}
		if props.Expiration != "" {
			return 0, fmt.Errorf("%w: per-message expiration is not supported", ErrPreconditionFailed)
		}
		if props.Priority != 0 {
			return 0, fmt.Errorf("%w: message priority is not supported", ErrPreconditionFailed)
		}
	}
	b.mu.RLock()
	defer b.mu.RUnlock()
	ex, ok := b.exchanges[exchange]
	if !ok {
		return 0, ErrNotFound
	}
	if ex.Internal {
		return 0, ErrAccessRefused
	}
	targets := b.route(ex, routingKey, props)
	if len(targets) == 0 {
		return 0, nil
	}
	for _, target := range targets {
		if b.queues[target] == nil {
			return 0, fmt.Errorf("binding targets missing queue %s", target)
		}
	}
	reservations, err := b.reservePublishCapacity(targets)
	if err != nil {
		return 0, err
	}
	defer releasePublishCapacity(reservations)
	persistent := props != nil && props.DeliveryMode == amqp.DeliveryPersistent
	if persistent {
		var durableTargets, transientTargets []string
		for _, target := range targets {
			if b.queues[target].Durable {
				durableTargets = append(durableTargets, target)
			} else {
				transientTargets = append(transientTargets, target)
			}
		}
		if len(durableTargets) > 0 {
			message := &storage.MessageRecord{
				Body: body, ContentType: props.ContentType, ContentEncoding: props.ContentEncoding,
				Headers: storage.Table(props.Headers), DeliveryMode: props.DeliveryMode,
				Priority: props.Priority, CorrelationID: props.CorrelationID, ReplyTo: props.ReplyTo,
				Expiration: props.Expiration, MessageID: props.MessageID, Timestamp: props.Timestamp,
				Type: props.Type, UserID: props.UserID, AppID: props.AppID, Exchange: exchange,
				RoutingKey: routingKey, CreatedAt: time.Now().UnixMilli(),
			}
			entries, err := b.store.PublishPersistent(message, durableTargets)
			if err != nil {
				return 0, b.recordStorageFailure(err)
			}
			for _, entry := range entries {
				q := b.queues[entry.Queue]
				commitPublishCapacity(reservations, entry.Queue, func() {
					q.ready = append(q.ready, entry.Index)
				})
			}
		}
		if len(transientTargets) > 0 {
			msgID := b.msgID.Add(1)
			for _, target := range transientTargets {
				if err := b.enqueueReserved(target, exchange, routingKey, props, body, msgID, reservations); err != nil {
					return 0, err
				}
			}
		}
	} else {
		msgID := b.msgID.Add(1)
		for _, target := range targets {
			if err := b.enqueueReserved(target, exchange, routingKey, props, body, msgID, reservations); err != nil {
				return 0, err
			}
		}
	}
	for _, target := range targets {
		b.addQueueMetric(target, func(m *QueueMetrics) { m.Published++ })
	}
	b.notifyDispatch()
	return len(targets), nil
}

// reservePublishCapacity atomically accounts for publications that have not
// reached a queue's ready list yet. This closes the race between concurrent
// publisher confirms without holding queue locks during storage transactions.
type capacityReservation struct {
	name     string
	queue    *Queue
	counted  bool
	consumed bool
}

func (b *Broker) reservePublishCapacity(targets []string) ([]*capacityReservation, error) {
	reservations := make([]*capacityReservation, 0, len(targets))
	for _, name := range targets {
		q := b.queues[name]
		q.mu.Lock()
		if q.maxLength > 0 && uint64(len(q.ready))+uint64(q.reserved) >= uint64(q.maxLength) {
			q.mu.Unlock()
			releasePublishCapacity(reservations)
			return nil, fmt.Errorf("%w: queue %q reached x-max-length=%d", ErrQueueFull, name, q.maxLength)
		}
		counted := q.maxLength > 0
		if counted {
			q.reserved++
		}
		q.mu.Unlock()
		reservations = append(reservations, &capacityReservation{name: name, queue: q, counted: counted})
	}
	return reservations, nil
}

func releasePublishCapacity(reservations []*capacityReservation) {
	for _, reservation := range reservations {
		if reservation.counted && !reservation.consumed {
			reservation.queue.mu.Lock()
			reservation.queue.reserved--
			reservation.queue.mu.Unlock()
			reservation.consumed = true
		}
	}
}

func commitPublishCapacity(reservations []*capacityReservation, name string, commit func()) {
	for _, reservation := range reservations {
		if reservation.name != name {
			continue
		}
		reservation.queue.mu.Lock()
		if reservation.counted {
			reservation.queue.reserved--
		}
		commit()
		reservation.consumed = true
		reservation.queue.mu.Unlock()
		return
	}
}

// Get reserves the next ready message for Basic.Get.
func (b *Broker) Get(queue string) (*GetDelivery, error) {
	return b.GetFor("", queue)
}

// GetFor reserves a message after enforcing exclusive ownership.
func (b *Broker) GetFor(sessionID, queue string) (*GetDelivery, error) {
	b.mu.RLock()
	q := b.queues[queue]
	b.mu.RUnlock()
	if q == nil {
		return nil, ErrNotFound
	}
	if err := checkQueueOwner(q, sessionID); err != nil {
		return nil, err
	}

	q.mu.Lock()
	if len(q.ready) == 0 {
		q.mu.Unlock()
		return nil, nil
	}
	rec := q.ready[0]
	q.ready = q.ready[1:]
	remaining := len(q.ready)
	q.mu.Unlock()

	props, body, exchange, routingKey, err := b.loadDelivery(queue, rec)
	if err != nil {
		q.mu.Lock()
		q.ready = append([]*storage.IndexRecord{rec}, q.ready...)
		q.mu.Unlock()
		return nil, err
	}
	rec.Deliveries = incrementDeliveries(rec.Deliveries)
	if rec.Seq != 0 {
		if err := b.store.SetIndexState(queue, rec.Seq, storage.IndexDelivered, rec.Deliveries); err != nil {
			q.mu.Lock()
			q.ready = append([]*storage.IndexRecord{rec}, q.ready...)
			q.mu.Unlock()
			return nil, b.recordStorageFailure(err)
		}
	}
	rec.State = storage.IndexDelivered
	q.mu.Lock()
	key := entryKey(rec)
	q.delivered[key] = rec
	q.deliveredAt[key] = time.Now()
	q.mu.Unlock()
	return &GetDelivery{
		Queue: queue, Seq: rec.Seq, MsgID: rec.MsgID, Deliveries: rec.Deliveries,
		Redelivered: rec.Deliveries > 1, Exchange: exchange, RoutingKey: routingKey,
		Properties: props, Body: body, MessageCount: uint32(remaining),
	}, nil
}

// ReleaseSession removes exclusive queues owned by a disconnected session.
func (b *Broker) ReleaseSession(sessionID string) {
	if sessionID == "" {
		return
	}
	b.mu.RLock()
	var owned []string
	for name, queue := range b.queues {
		if queue.Exclusive && queue.Owner == sessionID {
			owned = append(owned, name)
		}
	}
	b.mu.RUnlock()
	for _, name := range owned {
		if _, err := b.deleteQueue(sessionID, name, false, false, true); err != nil && !errors.Is(err, ErrNotFound) {
			b.log.Error("release exclusive queue failed", "queue", name, "session", sessionID, "err", err)
		}
	}
}

// RollbackGet makes a failed Basic.Get response visible again.
func (b *Broker) RollbackGet(delivery *GetDelivery) error {
	if delivery == nil {
		return nil
	}
	return b.Nack(delivery.Queue, delivery.Seq, delivery.MsgID, delivery.Deliveries, true)
}

func (b *Broker) loadDelivery(queue string, rec *storage.IndexRecord) (*amqp.MessageProperties, []byte, string, string, error) {
	if rec.Seq != 0 {
		msg, err := b.store.LoadMessage(rec.MsgID)
		if err != nil {
			return nil, nil, "", "", b.recordStorageFailure(err)
		}
		props := &amqp.MessageProperties{
			ContentType: msg.ContentType, ContentEncoding: msg.ContentEncoding,
			Headers: amqpHeaders(msg.Headers), DeliveryMode: msg.DeliveryMode,
			Priority: msg.Priority, CorrelationID: msg.CorrelationID, ReplyTo: msg.ReplyTo,
			Expiration: msg.Expiration, MessageID: msg.MessageID, Timestamp: msg.Timestamp,
			Type: msg.Type, UserID: msg.UserID, AppID: msg.AppID,
		}
		return props, msg.Body, msg.Exchange, msg.RoutingKey, nil
	}

	b.mu.RLock()
	q := b.queues[queue]
	b.mu.RUnlock()
	if q == nil {
		return nil, nil, "", "", ErrNotFound
	}
	q.mu.Lock()
	transient := q.transient[rec.MsgID]
	q.mu.Unlock()
	if transient == nil {
		return nil, nil, "", "", fmt.Errorf("transient message %d not found", rec.MsgID)
	}
	return transient.props, transient.body, transient.exchange, transient.routingKey, nil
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
	return b.enqueueReserved(queueName, exchange, routingKey, props, body, msgID, nil)
}

func (b *Broker) enqueueReserved(queueName, exchange, routingKey string, props *amqp.MessageProperties, body []byte, msgID uint64, reservations []*capacityReservation) error {
	q := b.queues[queueName]
	if q == nil {
		return fmt.Errorf("queue %s vanished", queueName)
	}
	commit := func() {
		if q.transient == nil {
			q.transient = make(map[uint64]*transientRecord)
		}
		q.transient[msgID] = &transientRecord{
			props: props, body: body, exchange: exchange, routingKey: routingKey,
		}
		q.ready = append(q.ready, &storage.IndexRecord{
			MsgID: msgID, State: storage.IndexReady, Seq: 0, EnqueuedAt: time.Now().UnixMilli(),
		})
	}
	if reservations != nil {
		commitPublishCapacity(reservations, queueName, commit)
	} else {
		q.mu.Lock()
		commit()
		q.mu.Unlock()
	}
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
	for {
		q.mu.Lock()
		if time.Now().Before(q.deadLetterRetryAt) {
			q.mu.Unlock()
			return
		}
		if len(q.consumers) == 0 || len(q.ready) == 0 {
			q.mu.Unlock()
			return
		}
		var consumer *Consumer
		for checked := 0; checked < len(q.consumers); checked++ {
			candidate := q.consumers[q.nextConsumer%len(q.consumers)]
			q.nextConsumer++
			if candidate.NoAck || candidate.Channel.CanAccept(candidate.Tag) {
				consumer = candidate
				break
			}
		}
		if consumer == nil {
			q.mu.Unlock()
			return
		}
		rec := q.ready[0]
		q.ready = q.ready[1:]
		limitReached := q.deliveryLimit > 0 && rec.Deliveries >= q.deliveryLimit
		q.mu.Unlock()
		if limitReached {
			b.deadLetterOrRestore(q, rec, "delivery_limit")
			return
		}
		if err := b.deliverToConsumer(q.Name, consumer, rec); err != nil {
			q.mu.Lock()
			q.ready = append([]*storage.IndexRecord{rec}, q.ready...)
			q.mu.Unlock()
			return
		}
	}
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
			return b.recordStorageFailure(err)
		}
		props = &amqp.MessageProperties{
			ContentType:     msg.ContentType,
			ContentEncoding: msg.ContentEncoding,
			Headers:         amqpHeaders(msg.Headers),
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
	rec.Deliveries = incrementDeliveries(rec.Deliveries)
	if rec.Seq != 0 {
		if err := b.store.SetIndexState(queueName, rec.Seq, storage.IndexDelivered, rec.Deliveries); err != nil {
			return b.recordStorageFailure(err)
		}
	}
	if c.NoAck {
		if err := c.Channel.Deliver(c.Tag, 0, rec.Deliveries > 1, exchange, routingKey, props, body); err != nil {
			if rec.Seq != 0 {
				if rollbackErr := b.store.SetIndexState(queueName, rec.Seq, storage.IndexReady, rec.Deliveries); rollbackErr != nil {
					b.recordStorageFailure(rollbackErr)
					return errors.Join(err, fmt.Errorf("restore ready state: %w", rollbackErr))
				}
			}
			return err
		}
		if err := b.settle(queueName, rec.Seq, rec.MsgID); err != nil {
			return err
		}
		b.addQueueMetric(queueName, func(m *QueueMetrics) { m.Delivered++; m.Acked++ })
		return nil
	}
	deliveryTag, ok := c.Channel.ReserveUnacked(c.Tag, queueName, rec.Seq, rec.MsgID, rec.Deliveries)
	if !ok {
		creditErr := fmt.Errorf("consumer has no delivery credit")
		if rec.Seq != 0 {
			if err := b.store.SetIndexState(queueName, rec.Seq, storage.IndexReady, rec.Deliveries); err != nil {
				b.recordStorageFailure(err)
				return errors.Join(creditErr, fmt.Errorf("restore ready state: %w", err))
			}
		}
		return creditErr
	}
	q := b.queues[queueName]
	q.mu.Lock()
	key := entryKey(rec)
	q.delivered[key] = rec
	q.deliveredAt[key] = time.Now()
	q.mu.Unlock()
	if err := c.Channel.Deliver(c.Tag, deliveryTag, rec.Deliveries > 1, exchange, routingKey, props, body); err != nil {
		c.Channel.ReleaseUnacked(deliveryTag)
		q.mu.Lock()
		delete(q.delivered, entryKey(rec))
		delete(q.deliveredAt, entryKey(rec))
		q.mu.Unlock()
		if rec.Seq != 0 {
			if rollbackErr := b.store.SetIndexState(queueName, rec.Seq, storage.IndexReady, rec.Deliveries); rollbackErr != nil {
				b.recordStorageFailure(rollbackErr)
				return errors.Join(err, fmt.Errorf("restore ready state: %w", rollbackErr))
			}
		}
		return err
	}
	b.addQueueMetric(queueName, func(m *QueueMetrics) {
		m.Delivered++
		if rec.Deliveries > 1 {
			m.Redelivered++
		}
	})
	return nil
}

// Ack acknowledges a delivery. For persistent messages we delete them.
func (b *Broker) Ack(queue string, seq, msgID uint64) error {
	if err := b.settle(queue, seq, msgID); err != nil {
		return err
	}
	b.addQueueMetric(queue, func(m *QueueMetrics) { m.Acked++ })
	b.notifyDispatch()
	return nil
}

// Nack requeues or dead-letters a message.
func (b *Broker) Nack(queue string, seq, msgID uint64, deliveries uint32, requeue bool) error {
	b.mu.RLock()
	q := b.queues[queue]
	b.mu.RUnlock()
	if q == nil {
		return ErrNotFound
	}
	key := seq
	if key == 0 {
		key = msgID
	}
	q.mu.Lock()
	rec := q.delivered[key]
	q.mu.Unlock()
	if rec == nil {
		rec = &storage.IndexRecord{MsgID: msgID, Seq: seq, Deliveries: deliveries}
	}
	if requeue {
		if q.deliveryLimit > 0 && rec.Deliveries >= q.deliveryLimit {
			b.addQueueMetric(queue, func(m *QueueMetrics) { m.Rejected++ })
			b.deadLetterOrRestore(q, rec, "delivery_limit")
			return nil
		}
		if seq != 0 {
			if err := b.store.Requeue(queue, seq, rec.Deliveries); err != nil {
				return b.recordStorageFailure(err)
			}
		}
		rec.State = storage.IndexReady
		q.mu.Lock()
		if q.delivered[key] == rec {
			delete(q.delivered, key)
			delete(q.deliveredAt, key)
		}
		q.ready = append(q.ready, rec)
		q.mu.Unlock()
		b.addQueueMetric(queue, func(m *QueueMetrics) { m.Requeued++ })
		b.notifyDispatch()
		return nil
	} else {
		b.addQueueMetric(queue, func(m *QueueMetrics) { m.Rejected++ })
		if q.dlxSet {
			b.deadLetterOrRestore(q, rec, "rejected")
			return nil
		}
		return b.settle(queue, seq, msgID)
	}
}

// Redeliver sends an in-flight delivery again to its original consumer.
func (b *Broker) Redeliver(queueName, consumerTag string, deliveryTag, seq, msgID uint64, deliveries uint32) error {
	b.mu.RLock()
	q := b.queues[queueName]
	b.mu.RUnlock()
	if q == nil {
		return ErrNotFound
	}
	q.mu.Lock()
	var consumer *Consumer
	for _, candidate := range q.consumers {
		if candidate.Tag == consumerTag {
			consumer = candidate
			break
		}
	}
	record := q.delivered[func() uint64 {
		if seq != 0 {
			return seq
		}
		return msgID
	}()]
	q.mu.Unlock()
	if consumer == nil {
		return fmt.Errorf("consumer %s not found", consumerTag)
	}
	if q.deliveryLimit > 0 && record != nil && record.Deliveries >= q.deliveryLimit {
		if err := b.deadLetter(q, record, "delivery_limit"); err != nil {
			return err
		}
		return ErrDeliveryLimitReached
	}
	var props *amqp.MessageProperties
	var body []byte
	var exchange, routingKey string
	if seq != 0 {
		message, err := b.store.LoadMessage(msgID)
		if err != nil {
			return b.recordStorageFailure(err)
		}
		props = &amqp.MessageProperties{
			ContentType: message.ContentType, ContentEncoding: message.ContentEncoding,
			Headers: amqpHeaders(message.Headers), DeliveryMode: message.DeliveryMode,
			Priority: message.Priority, CorrelationID: message.CorrelationID,
			ReplyTo: message.ReplyTo, Expiration: message.Expiration, MessageID: message.MessageID,
			Timestamp: message.Timestamp, Type: message.Type, UserID: message.UserID, AppID: message.AppID,
		}
		body, exchange, routingKey = message.Body, message.Exchange, message.RoutingKey
		if err := b.store.SetIndexState(queueName, seq, storage.IndexDelivered, deliveries); err != nil {
			return b.recordStorageFailure(err)
		}
	} else {
		q.mu.Lock()
		transient := q.transient[msgID]
		q.mu.Unlock()
		if transient == nil {
			return fmt.Errorf("transient message %d not found", msgID)
		}
		props, body, exchange, routingKey = transient.props, transient.body, transient.exchange, transient.routingKey
	}
	if err := consumer.Channel.Deliver(consumerTag, deliveryTag, true, exchange, routingKey, props, body); err != nil {
		return err
	}
	b.addQueueMetric(queueName, func(m *QueueMetrics) { m.Delivered++; m.Redelivered++ })
	q.mu.Lock()
	if record := q.delivered[func() uint64 {
		if seq != 0 {
			return seq
		}
		return msgID
	}()]; record != nil {
		record.Deliveries = deliveries
	}
	q.mu.Unlock()
	return nil
}

func (b *Broker) deadLetterOrRestore(source *Queue, rec *storage.IndexRecord, reason string) {
	if err := b.deadLetter(source, rec, reason); err != nil {
		b.addQueueMetric(source.Name, func(m *QueueMetrics) { m.DeadLetterFailures++ })
		b.log.Error("dead-letter failed; restoring source message", "queue", source.Name, "seq", rec.Seq, "reason", reason, "err", err)
		if rec.Seq != 0 {
			if restoreErr := b.store.SetIndexState(source.Name, rec.Seq, storage.IndexReady, rec.Deliveries); restoreErr != nil {
				b.recordStorageFailure(restoreErr)
				b.log.Error("dead-letter source restore failed", "queue", source.Name, "seq", rec.Seq, "err", restoreErr)
			}
		}
		rec.State = storage.IndexReady
		source.mu.Lock()
		delete(source.delivered, entryKey(rec))
		delete(source.deliveredAt, entryKey(rec))
		source.ready = append(source.ready, rec)
		if source.deadLetterFailures < 8 {
			source.deadLetterFailures++
		}
		delay := 100 * time.Millisecond * time.Duration(1<<source.deadLetterFailures)
		if delay > 30*time.Second {
			delay = 30 * time.Second
		}
		source.deadLetterRetryAt = time.Now().Add(delay)
		source.mu.Unlock()
		return
	}
	source.mu.Lock()
	source.deadLetterFailures = 0
	source.deadLetterRetryAt = time.Time{}
	source.mu.Unlock()
}

func (b *Broker) deadLetter(source *Queue, rec *storage.IndexRecord, reason string) error {
	if !source.dlxSet {
		if err := b.settle(source.Name, rec.Seq, rec.MsgID); err != nil {
			return err
		}
		return nil
	}

	var props *amqp.MessageProperties
	var body []byte
	var originalExchange string
	var originalRoutingKey string
	var persistentMessage *storage.MessageRecord
	if rec.Seq != 0 {
		message, err := b.store.LoadMessage(rec.MsgID)
		if err != nil {
			return b.recordStorageFailure(err)
		}
		persistentMessage = message
		originalExchange = message.Exchange
		originalRoutingKey = message.RoutingKey
		props = propertiesFromMessage(message)
		body = message.Body
	} else {
		source.mu.Lock()
		transient := source.transient[rec.MsgID]
		source.mu.Unlock()
		if transient == nil {
			return fmt.Errorf("transient message %d not found", rec.MsgID)
		}
		props, body = cloneProperties(transient.props), transient.body
		originalExchange, originalRoutingKey = transient.exchange, transient.routingKey
	}
	if props == nil {
		props = &amqp.MessageProperties{}
	}
	props.Headers = addDeathHeader(props.Headers, source.Name, originalExchange, originalRoutingKey, reason, time.Now())
	routingKey := originalRoutingKey
	if source.dlxRoutingKey != "" {
		routingKey = source.dlxRoutingKey
	}

	b.mu.RLock()
	defer b.mu.RUnlock()
	exchange := b.exchanges[source.dlx]
	if exchange == nil {
		return fmt.Errorf("dead-letter exchange %q not found", source.dlx)
	}
	targets := b.route(exchange, routingKey, props)
	targetQueues := make(map[string]*Queue, len(targets))
	for _, target := range targets {
		targetQueues[target] = b.queues[target]
	}
	if len(targets) == 0 {
		return fmt.Errorf("dead-letter exchange %q has no route for %q", source.dlx, routingKey)
	}
	for _, target := range targets {
		if targetQueues[target] == nil {
			return fmt.Errorf("dead-letter target queue %q not found", target)
		}
	}
	reservations, err := b.reservePublishCapacity(targets)
	if err != nil {
		return fmt.Errorf("dead-letter destination unavailable: %w", err)
	}
	defer releasePublishCapacity(reservations)

	if rec.Seq != 0 {
		clone := *persistentMessage
		clone.ID = 0
		clone.Headers = storage.Table(props.Headers)
		clone.Exchange = source.dlx
		clone.RoutingKey = routingKey
		var durableTargets, transientTargets []string
		for _, target := range targets {
			if targetQueues[target].Durable {
				durableTargets = append(durableTargets, target)
			} else {
				transientTargets = append(transientTargets, target)
			}
		}
		var entries []storage.QueueEntry
		var err error
		if len(durableTargets) > 0 {
			entries, err = b.store.DeadLetter(source.Name, rec.Seq, rec.MsgID, &clone, durableTargets)
		} else {
			err = b.store.Settle(source.Name, rec.Seq, rec.MsgID)
		}
		if err != nil {
			return b.recordStorageFailure(err)
		}
		for _, entry := range entries {
			target := targetQueues[entry.Queue]
			commitPublishCapacity(reservations, entry.Queue, func() {
				target.ready = append(target.ready, entry.Index)
			})
			b.addQueueMetric(entry.Queue, func(m *QueueMetrics) { m.Published++ })
		}
		if len(transientTargets) > 0 {
			newID := b.msgID.Add(1)
			for _, target := range transientTargets {
				if err := b.enqueueReserved(target, source.dlx, routingKey, props, body, newID, reservations); err != nil {
					return err
				}
				b.addQueueMetric(target, func(m *QueueMetrics) { m.Published++ })
			}
		}
	} else {
		newID := b.msgID.Add(1)
		for _, target := range targets {
			if err := b.enqueueReserved(target, source.dlx, routingKey, props, body, newID, reservations); err != nil {
				return err
			}
			b.addQueueMetric(target, func(m *QueueMetrics) { m.Published++ })
		}
		source.mu.Lock()
		delete(source.transient, rec.MsgID)
		source.mu.Unlock()
	}
	source.mu.Lock()
	delete(source.delivered, entryKey(rec))
	delete(source.deliveredAt, entryKey(rec))
	source.mu.Unlock()
	b.addQueueMetric(source.Name, func(m *QueueMetrics) { m.DeadLettered++ })
	b.notifyDispatch()
	return nil
}

func cloneProperties(props *amqp.MessageProperties) *amqp.MessageProperties {
	if props == nil {
		return &amqp.MessageProperties{}
	}
	clone := *props
	clone.Headers = cloneHeaders(props.Headers)
	return &clone
}

func cloneHeaders(headers amqp.Table) amqp.Table {
	clone := make(amqp.Table, len(headers)+1)
	for key, value := range headers {
		clone[key] = value
	}
	return clone
}

func amqpHeaders(headers storage.Table) amqp.Table {
	converted := make(amqp.Table, len(headers))
	for key, value := range headers {
		converted[key] = amqpHeaderValue(key, value)
	}
	return converted
}

func amqpHeaderValue(key string, value interface{}) interface{} {
	switch typed := value.(type) {
	case storage.Table:
		table := make(amqp.Table, len(typed))
		for nestedKey, nestedValue := range typed {
			table[nestedKey] = amqpHeaderValue(nestedKey, nestedValue)
		}
		return table
	case map[string]interface{}:
		table := make(amqp.Table, len(typed))
		for nestedKey, nestedValue := range typed {
			table[nestedKey] = amqpHeaderValue(nestedKey, nestedValue)
		}
		return table
	case []interface{}:
		array := make([]interface{}, len(typed))
		for i, nestedValue := range typed {
			array[i] = amqpHeaderValue("", nestedValue)
		}
		return array
	case float64:
		if key == "time" {
			return amqp.Timestamp(int64(typed))
		}
		if typed == float64(int64(typed)) {
			return int64(typed)
		}
		return typed
	case int64:
		if key == "time" {
			return amqp.Timestamp(typed)
		}
		return typed
	default:
		return value
	}
}

func addDeathHeader(headers amqp.Table, queue, exchange, routingKey, reason string, now time.Time) amqp.Table {
	updated := cloneHeaders(headers)
	var existing []interface{}
	if raw, ok := updated["x-death"].([]interface{}); ok {
		existing = raw
	}
	var kept []interface{}
	count := int64(1)
	for _, raw := range existing {
		var table amqp.Table
		switch value := raw.(type) {
		case amqp.Table:
			table = value
		case map[string]interface{}:
			table = amqp.Table(value)
		default:
			kept = append(kept, raw)
			continue
		}
		if fmt.Sprint(table["queue"]) == queue && fmt.Sprint(table["reason"]) == reason {
			if value, ok := numericInt64(table["count"]); ok {
				count = value + 1
			}
			continue
		}
		kept = append(kept, table)
	}
	death := amqp.Table{
		"queue": queue, "exchange": exchange, "routing-keys": []interface{}{routingKey},
		"reason": reason, "count": count, "time": amqp.Timestamp(now.Unix()),
	}
	updated["x-death"] = append([]interface{}{death}, kept...)
	if _, ok := updated["x-first-death-queue"]; !ok {
		updated["x-first-death-queue"] = queue
		updated["x-first-death-reason"] = reason
		updated["x-first-death-exchange"] = exchange
	}
	updated["x-last-death-queue"] = queue
	updated["x-last-death-reason"] = reason
	updated["x-last-death-exchange"] = exchange
	return updated
}

func propertiesFromMessage(message *storage.MessageRecord) *amqp.MessageProperties {
	return &amqp.MessageProperties{
		ContentType: message.ContentType, ContentEncoding: message.ContentEncoding,
		Headers: amqpHeaders(message.Headers), DeliveryMode: message.DeliveryMode,
		Priority: message.Priority, CorrelationID: message.CorrelationID,
		ReplyTo: message.ReplyTo, Expiration: message.Expiration, MessageID: message.MessageID,
		Timestamp: message.Timestamp, Type: message.Type, UserID: message.UserID, AppID: message.AppID,
	}
}

func numericInt64(value interface{}) (int64, bool) {
	if n, ok := toInt64(value); ok {
		return n, true
	}
	if n, ok := value.(float64); ok {
		return int64(n), true
	}
	return 0, false
}

func (b *Broker) settle(queue string, seq, msgID uint64) error {
	b.mu.RLock()
	q := b.queues[queue]
	b.mu.RUnlock()
	if seq != 0 {
		if err := b.store.Settle(queue, seq, msgID); err != nil {
			return b.recordStorageFailure(err)
		}
	}
	if q != nil {
		q.mu.Lock()
		delete(q.delivered, func() uint64 {
			if seq != 0 {
				return seq
			}
			return msgID
		}())
		delete(q.deliveredAt, func() uint64 {
			if seq != 0 {
				return seq
			}
			return msgID
		}())
		if seq == 0 {
			delete(q.transient, msgID)
		}
		q.mu.Unlock()
	}
	return nil
}

func entryKey(rec *storage.IndexRecord) uint64 {
	if rec.Seq != 0 {
		return rec.Seq
	}
	return rec.MsgID
}

func incrementDeliveries(deliveries uint32) uint32 {
	if deliveries == math.MaxUint32 {
		return deliveries
	}
	return deliveries + 1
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
		oldestEnqueuedAt := int64(0)
		for _, record := range q.ready {
			if record.EnqueuedAt > 0 && (oldestEnqueuedAt == 0 || record.EnqueuedAt < oldestEnqueuedAt) {
				oldestEnqueuedAt = record.EnqueuedAt
			}
		}
		oldestAge := float64(0)
		if oldestEnqueuedAt > 0 {
			oldestAge = time.Since(time.UnixMilli(oldestEnqueuedAt)).Seconds()
			if oldestAge < 0 {
				oldestAge = 0
			}
		}
		oldestInFlightAge := float64(0)
		for _, deliveredAt := range q.deliveredAt {
			age := time.Since(deliveredAt).Seconds()
			if age > oldestInFlightAge {
				oldestInFlightAge = age
			}
		}
		out = append(out, QueueInfo{
			Name: q.Name, Ready: len(q.ready), InFlight: len(q.delivered), Consumers: len(q.consumers),
			Durable: q.Durable, Exclusive: q.Exclusive, AutoDelete: q.AutoDelete,
			OldestMessageAgeSeconds: oldestAge, OldestInFlightAgeSeconds: oldestInFlightAge,
			MaxLength: q.maxLength,
		})
		q.mu.Unlock()
	}
	return out
}

// QueueInfo is a snapshot used by the management API.
type QueueInfo struct {
	Name                     string
	Ready                    int
	InFlight                 int
	Consumers                int
	Durable                  bool
	Exclusive                bool
	AutoDelete               bool
	OldestMessageAgeSeconds  float64
	OldestInFlightAgeSeconds float64
	MaxLength                uint32
}

// QueueMetrics contains monotonic queue-scoped operational counters.
type QueueMetrics struct {
	Published, Confirmed, Delivered, Acked, Rejected, Requeued, Redelivered, DeadLettered, DeadLetterFailures uint64
}

// MetricsSnapshot returns a consistent copy of broker counters.
func (b *Broker) MetricsSnapshot() (map[string]QueueMetrics, uint64, uint64, time.Time) {
	b.metricsMu.Lock()
	defer b.metricsMu.Unlock()
	out := make(map[string]QueueMetrics, len(b.metrics))
	for name, metric := range b.metrics {
		out[name] = *metric
	}
	return out, b.authFailures, b.storageFailures, b.startedAt
}

// RecordConfirm records a successful publisher confirmation for each target.
func (b *Broker) RecordConfirm(exchange, routingKey string, props *amqp.MessageProperties) {
	b.mu.RLock()
	ex := b.exchanges[exchange]
	var targets []string
	if ex != nil {
		targets = b.route(ex, routingKey, props)
	}
	b.mu.RUnlock()
	for _, target := range targets {
		b.addQueueMetric(target, func(m *QueueMetrics) { m.Confirmed++ })
	}
}

// RecordAuthFailure increments the broker-wide authentication failure count.
func (b *Broker) RecordAuthFailure() { b.metricsMu.Lock(); b.authFailures++; b.metricsMu.Unlock() }

// RecordStorageFailure increments the broker-wide storage failure count.
func (b *Broker) RecordStorageFailure() {
	b.metricsMu.Lock()
	b.storageFailures++
	b.metricsMu.Unlock()
}

func (b *Broker) addQueueMetric(queue string, update func(*QueueMetrics)) {
	b.metricsMu.Lock()
	m := b.metrics[queue]
	if m == nil {
		m = &QueueMetrics{}
		b.metrics[queue] = m
	}
	update(m)
	b.metricsMu.Unlock()
}

func (b *Broker) recordStorageFailure(err error) error {
	if err != nil {
		b.metricsMu.Lock()
		b.storageFailures++
		b.metricsMu.Unlock()
	}
	return err
}

// ---- helpers ----

func checkQueueOwner(queue *Queue, sessionID string) error {
	if queue.Exclusive && queue.Owner != sessionID {
		return ErrResourceLocked
	}
	return nil
}

func (b *Broker) newQueue(name string, durable, exclusive, autoDelete bool, args amqp.Table) *Queue {
	q := &Queue{
		Name: name, Durable: durable, Exclusive: exclusive, AutoDelete: autoDelete,
		Arguments: args, delivered: make(map[uint64]*storage.IndexRecord),
		deliveredAt: make(map[uint64]time.Time), redelivered: make(map[uint64]bool),
		lastActive: time.Now(),
	}
	if args != nil {
		if v, ok := args["x-dead-letter-exchange"]; ok {
			if s, ok := v.(string); ok {
				q.dlx, q.dlxSet = s, true
			}
		}
		if v, ok := args["x-dead-letter-routing-key"]; ok {
			q.dlxRoutingKey, _ = v.(string)
		}
		if v, ok := args["x-delivery-limit"]; ok {
			if n, ok := toInt(v); ok {
				q.deliveryLimit = uint32(n)
			}
		}
		if v, ok := args["x-max-length"]; ok {
			if n, ok := toInt(v); ok {
				q.maxLength = uint32(n)
			}
		}
		if v, ok := args["x-overflow"]; ok {
			q.overflow, _ = v.(string)
		}
	}
	return q
}

func validateQueueArgs(args amqp.Table) error {
	if args == nil {
		return nil
	}
	if value, ok := args["x-dead-letter-exchange"]; ok {
		if _, valid := value.(string); !valid {
			return fmt.Errorf("%w: x-dead-letter-exchange must be a string", ErrPreconditionFailed)
		}
	}
	if value, ok := args["x-dead-letter-routing-key"]; ok {
		if _, valid := value.(string); !valid {
			return fmt.Errorf("%w: x-dead-letter-routing-key must be a string", ErrPreconditionFailed)
		}
	}
	if value, ok := args["x-delivery-limit"]; ok {
		n, valid := toInt(value)
		if !valid || n < 1 || n > 255 {
			return fmt.Errorf("%w: x-delivery-limit must be between 1 and 255", ErrPreconditionFailed)
		}
	}
	if value, ok := args["x-max-length"]; ok {
		n, valid := toInt(value)
		if !valid || n < 1 || n > 10_000_000 {
			return fmt.Errorf("%w: x-max-length must be between 1 and 10000000", ErrPreconditionFailed)
		}
		if _, hasOverflow := args["x-overflow"]; !hasOverflow {
			return fmt.Errorf("%w: x-max-length requires x-overflow=reject-publish", ErrPreconditionFailed)
		}
	}
	if value, ok := args["x-overflow"]; ok {
		overflow, valid := value.(string)
		if !valid || overflow != "reject-publish" {
			return fmt.Errorf("%w: x-overflow must be reject-publish", ErrPreconditionFailed)
		}
		if _, hasLimit := args["x-max-length"]; !hasLimit {
			return fmt.Errorf("%w: x-overflow requires x-max-length", ErrPreconditionFailed)
		}
	}
	allowed := map[string]bool{
		"x-dead-letter-exchange": true, "x-dead-letter-routing-key": true,
		"x-delivery-limit": true, "x-max-length": true, "x-overflow": true,
	}
	for name := range args {
		if strings.HasPrefix(name, "x-") && !allowed[name] {
			return fmt.Errorf("%w: %s is not supported", ErrPreconditionFailed, name)
		}
	}
	if _, err := amqp.EncodeTableStrict(args); err != nil {
		return fmt.Errorf("%w: invalid queue arguments: %v", ErrPreconditionFailed, err)
	}
	return nil
}

func equalArgs(a, b amqp.Table) bool {
	encodedA, err := amqp.EncodeTableStrict(a)
	if err != nil {
		return false
	}
	encodedB, err := amqp.EncodeTableStrict(b)
	return err == nil && string(encodedA) == string(encodedB)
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
	case float64:
		if t == float64(int64(t)) {
			return int64(t), true
		}
	}
	return 0, false
}

func toInt(v interface{}) (int, bool) {
	n, ok := toInt64(v)
	return int(n), ok
}

func generateName() (string, error) {
	random := make([]byte, 16)
	if _, err := rand.Read(random); err != nil {
		return "", fmt.Errorf("generate queue name: %w", err)
	}
	return "amq.gen-" + base64.RawURLEncoding.EncodeToString(random), nil
}
