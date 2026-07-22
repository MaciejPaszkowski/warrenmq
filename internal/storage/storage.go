// Package storage provides a BadgerDB-backed persistence layer for the broker.
package storage

import (
	"bytes"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
	"github.com/maciej/warrenmq/internal/amqp"
	"github.com/maciej/warrenmq/internal/qualification"
	versionpkg "github.com/maciej/warrenmq/internal/version"
)

// Prefixes for keys stored in BadgerDB.
const (
	prefixExchange   = "x:"
	prefixQueue      = "q:"
	prefixBinding    = "b:"
	prefixMessage    = "m:"
	prefixIndex      = "i:"
	prefixSeq        = "s:"
	prefixMessageSeq = "s:message"
	prefixVersion    = "v:version"
	prefixHealth     = "h:probe:"
)

var healthProbeSequence atomic.Uint64

// ExchangeRecord stores durable exchange metadata.
type ExchangeRecord struct {
	Name       string `json:"name"`
	Type       string `json:"type"`
	Durable    bool   `json:"durable"`
	AutoDelete bool   `json:"auto_delete"`
	Internal   bool   `json:"internal"`
	Arguments  Table  `json:"arguments"`
}

// QueueRecord stores durable queue metadata.
type QueueRecord struct {
	Name       string `json:"name"`
	Durable    bool   `json:"durable"`
	AutoDelete bool   `json:"auto_delete"`
	Exclusive  bool   `json:"exclusive"`
	Arguments  Table  `json:"arguments"`
}

// BindingRecord stores a binding between exchange and queue.
type BindingRecord struct {
	Exchange   string `json:"exchange"`
	Queue      string `json:"queue"`
	RoutingKey string `json:"routing_key"`
	Arguments  Table  `json:"arguments"`
}

// MessageRecord stores a persistent message body + properties.
type MessageRecord struct {
	ID              uint64 `json:"id"`
	Body            []byte `json:"body"`
	ContentType     string `json:"content_type"`
	ContentEncoding string `json:"content_encoding"`
	Headers         Table  `json:"headers"`
	DeliveryMode    uint8  `json:"delivery_mode"`
	Priority        uint8  `json:"priority"`
	CorrelationID   string `json:"correlation_id"`
	ReplyTo         string `json:"reply_to"`
	Expiration      string `json:"expiration"`
	MessageID       string `json:"message_id"`
	Timestamp       int64  `json:"timestamp"`
	Type            string `json:"type"`
	UserID          string `json:"user_id"`
	AppID           string `json:"app_id"`
	Exchange        string `json:"exchange"`
	RoutingKey      string `json:"routing_key"`
	CreatedAt       int64  `json:"created_at"`
	RefCount        uint32 `json:"ref_count"`
}

// Table is a JSON-friendly alias for an AMQP field table.
type Table map[string]interface{}

// MarshalJSON persists AMQP tables as a deterministic binary payload so
// numeric widths, byte arrays, timestamps, arrays, and nested tables survive
// a restart without JSON coercion.
func (t Table) MarshalJSON() ([]byte, error) {
	if t == nil {
		return []byte("null"), nil
	}
	encoded, err := amqp.EncodeTableStrict(amqp.Table(t))
	if err != nil {
		return nil, err
	}
	return json.Marshal(struct {
		AMQPTable string `json:"amqp_table"`
	}{AMQPTable: base64.StdEncoding.EncodeToString(encoded)})
}

// UnmarshalJSON accepts the lossless representation and legacy JSON objects.
// Legacy numeric type information was already lost and is preserved at the
// best fidelity available in the old record.
func (t *Table) UnmarshalJSON(data []byte) error {
	if bytes.Equal(data, []byte("null")) {
		*t = nil
		return nil
	}
	var wrapped struct {
		AMQPTable string `json:"amqp_table"`
	}
	if err := json.Unmarshal(data, &wrapped); err == nil && wrapped.AMQPTable != "" {
		encoded, err := base64.StdEncoding.DecodeString(wrapped.AMQPTable)
		if err != nil {
			return fmt.Errorf("decode AMQP table: %w", err)
		}
		decoded, err := amqp.NewReader(encoded).ReadTable()
		if err != nil {
			return fmt.Errorf("decode AMQP table: %w", err)
		}
		*t = Table(decoded)
		return nil
	}
	var legacy map[string]interface{}
	if err := json.Unmarshal(data, &legacy); err != nil {
		return err
	}
	*t = Table(legacy)
	return nil
}

// IndexState enumerates the lifecycle states of a queued message.
type IndexState uint8

const (
	IndexReady     IndexState = 0
	IndexDelivered IndexState = 1
	IndexAcked     IndexState = 2
)

// IndexRecord points at a message position within a queue.
type IndexRecord struct {
	MsgID      uint64
	State      IndexState
	Seq        uint64
	Deliveries uint32
	EnqueuedAt int64
}

// Stats holds summary counters for a queue.
type QueueStats struct {
	Name          string
	Ready         int
	Delivered     int
	Consumers     int
	TotalEnqueued uint64
}

// QueueEntry identifies one queue-owned reference to a persistent message.
type QueueEntry struct {
	Queue string
	Index *IndexRecord
}

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("storage: not found")

// Store wraps a BadgerDB instance with high-level broker operations.
type Store struct {
	db         *badger.DB
	path       string
	mu         sync.Mutex
	stopc      chan struct{}
	Failpoints *FailpointController
}

// Open creates or opens a BadgerDB store at path.
func Open(path string, syncWrites ...bool) (*Store, error) {
	sync := true
	if len(syncWrites) > 0 {
		sync = syncWrites[0]
	}
	opts := badger.DefaultOptions(path).
		WithLogger(nil).
		WithCompression(options.None).
		WithSyncWrites(sync).
		WithValueLogFileSize(64 << 20)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger: %w", err)
	}
	s := &Store{
		db:         db,
		path:       path,
		stopc:      make(chan struct{}),
		Failpoints: NewFailpointController(),
	}
	go s.gcLoop()
	return s, nil
}

// OpenReadOnly opens an existing BadgerDB without allowing mutations. Badger's
// lock remains held until Close, which makes it suitable for cold backup and
// offline verification while preventing a broker process from opening the
// same database for writes.
func OpenReadOnly(path string) (*Store, error) {
	opts := badger.DefaultOptions(path).
		WithLogger(nil).
		WithCompression(options.None).
		WithReadOnly(true)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger read-only: %w", err)
	}
	return &Store{
		db:         db,
		path:       path,
		stopc:      make(chan struct{}),
		Failpoints: NewFailpointController(),
	}, nil
}

func (s *Store) checkFailpoint(fp Failpoint) error {
	if s == nil || s.Failpoints == nil {
		return nil
	}
	return s.Failpoints.Check(fp)
}

// EnsureSchema initializes or migrates the on-disk schema.
func (s *Store) EnsureSchema() error {
	version, err := s.Version()
	if err != nil {
		return err
	}
	switch version {
	case "":
		return s.SetVersion(versionpkg.Schema)
	case versionpkg.Schema:
		return nil
	case "0.3.0", "0.2.0", "0.1.0":
		return s.migrateLegacyToCurrent()
	default:
		return fmt.Errorf("unsupported storage schema %q", version)
	}
}

func (s *Store) migrateLegacyToCurrent() error {
	type indexSnapshot struct {
		key   []byte
		queue string
		rec   *IndexRecord
	}
	type bindingSnapshot struct {
		key []byte
		rec BindingRecord
	}

	queues := make(map[string]QueueRecord)
	exchanges := make(map[string]ExchangeRecord)
	messages := make(map[uint64]MessageRecord)
	var indexes []indexSnapshot
	var bindings []bindingSnapshot

	if err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Rewind(); it.Valid(); it.Next() {
			key := it.Item().KeyCopy(nil)
			switch {
			case bytes.HasPrefix(key, []byte(prefixQueue)):
				var record QueueRecord
				if err := it.Item().Value(func(value []byte) error { return json.Unmarshal(value, &record) }); err != nil {
					return err
				}
				queues[record.Name] = record
			case bytes.HasPrefix(key, []byte(prefixExchange)):
				var record ExchangeRecord
				if err := it.Item().Value(func(value []byte) error { return json.Unmarshal(value, &record) }); err != nil {
					return err
				}
				exchanges[record.Name] = record
			case bytes.HasPrefix(key, []byte(prefixBinding)):
				var record BindingRecord
				if err := it.Item().Value(func(value []byte) error { return json.Unmarshal(value, &record) }); err != nil {
					return err
				}
				bindings = append(bindings, bindingSnapshot{key: key, rec: record})
			case bytes.HasPrefix(key, []byte(prefixMessage)):
				var record MessageRecord
				if err := it.Item().Value(func(value []byte) error { return json.Unmarshal(value, &record) }); err != nil {
					return err
				}
				if record.ID == 0 && len(key) == len(prefixMessage)+8 {
					record.ID = binary.BigEndian.Uint64(key[len(prefixMessage):])
				}
				messages[record.ID] = record
			case bytes.HasPrefix(key, []byte(prefixIndex)):
				queue, ok := queueNameFromIndexKey(key)
				if !ok {
					return fmt.Errorf("invalid index key %q", key)
				}
				var record *IndexRecord
				if err := it.Item().Value(func(value []byte) error {
					record = decodeIndex(value)
					return nil
				}); err != nil {
					return err
				}
				indexes = append(indexes, indexSnapshot{key: key, queue: queue, rec: record})
			}
		}
		return nil
	}); err != nil {
		return err
	}

	refs := make(map[uint64]uint32)
	mutations := make([]migrationMutation, 0, len(queues)+len(exchanges)+len(bindings)+len(messages)+len(indexes))
	for _, snapshot := range indexes {
		queue, queueOK := queues[snapshot.queue]
		_, messageOK := messages[snapshot.rec.MsgID]
		if !queueOK || !queue.Durable || !messageOK {
			mutations = append(mutations, migrationMutation{key: snapshot.key, delete: true})
			continue
		}
		refs[snapshot.rec.MsgID]++
		mutations = append(mutations, migrationMutation{key: snapshot.key, value: encodeIndex(snapshot.rec)})
	}
	for _, snapshot := range bindings {
		queue, queueOK := queues[snapshot.rec.Queue]
		exchange, exchangeOK := exchanges[snapshot.rec.Exchange]
		if snapshot.rec.Exchange == "" || !queueOK || !exchangeOK || !queue.Durable || !exchange.Durable {
			mutations = append(mutations, migrationMutation{key: snapshot.key, delete: true})
			continue
		}
		encoded, err := json.Marshal(&snapshot.rec)
		if err != nil {
			return err
		}
		newKey, err := bindingKey(snapshot.rec.Exchange, snapshot.rec.Queue, snapshot.rec.RoutingKey, snapshot.rec.Arguments)
		if err != nil {
			return err
		}
		if !bytes.Equal(snapshot.key, newKey) {
			mutations = append(mutations, migrationMutation{key: snapshot.key, delete: true})
		}
		mutations = append(mutations, migrationMutation{key: newKey, value: encoded})
	}
	var maxID uint64
	for id, record := range messages {
		if id > maxID {
			maxID = id
		}
		if refs[id] == 0 {
			mutations = append(mutations, migrationMutation{key: messageKey(id), delete: true})
			continue
		}
		record.RefCount = refs[id]
		encoded, err := json.Marshal(&record)
		if err != nil {
			return err
		}
		mutations = append(mutations, migrationMutation{key: messageKey(id), value: encoded})
	}
	for _, record := range queues {
		encoded, err := json.Marshal(&record)
		if err != nil {
			return err
		}
		mutations = append(mutations, migrationMutation{key: queueKey(record.Name), value: encoded})
	}
	for _, record := range exchanges {
		encoded, err := json.Marshal(&record)
		if err != nil {
			return err
		}
		mutations = append(mutations, migrationMutation{key: exchangeKey(record.Name), value: encoded})
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.applyMigrationMutations(mutations); err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := setUint64(txn, []byte(prefixMessageSeq), maxID); err != nil {
			return err
		}
		return txn.Set([]byte(prefixVersion), []byte(versionpkg.Schema))
	})
}

type migrationMutation struct {
	key    []byte
	value  []byte
	delete bool
}

func (s *Store) applyMigrationMutations(mutations []migrationMutation) error {
	const batchSize = 500
	for start := 0; start < len(mutations); start += batchSize {
		end := min(start+batchSize, len(mutations))
		if err := s.db.Update(func(txn *badger.Txn) error {
			for _, mutation := range mutations[start:end] {
				if mutation.delete {
					if err := txn.Delete(mutation.key); err != nil {
						return err
					}
					continue
				}
				if err := txn.Set(mutation.key, mutation.value); err != nil {
					return err
				}
			}
			return nil
		}); err != nil {
			return err
		}
	}
	return nil
}

func queueNameFromIndexKey(key []byte) (string, bool) {
	if !bytes.HasPrefix(key, []byte(prefixIndex)) {
		return "", false
	}
	rest := key[len(prefixIndex):]
	if len(rest) < 9 || rest[len(rest)-9] != ':' {
		return "", false
	}
	return string(rest[:len(rest)-9]), true
}

// Close flushes pending writes and closes the database.
func (s *Store) Close() error {
	close(s.stopc)
	return s.db.Close()
}

// gcLoop periodically runs value log garbage collection.
func (s *Store) gcLoop() {
	ticker := time.NewTicker(5 * time.Minute)
	defer ticker.Stop()
	for {
		select {
		case <-s.stopc:
			return
		case <-ticker.C:
			for err := error(nil); err == nil; {
				err = s.db.RunValueLogGC(0.5)
			}
		}
	}
}

// SetVersion stores the schema version.
func (s *Store) SetVersion(v string) error {
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set([]byte(prefixVersion), []byte(v))
	})
}

// Version reads the schema version.
func (s *Store) Version() (string, error) {
	var v string
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get([]byte(prefixVersion))
		if err != nil {
			return err
		}
		return item.Value(func(b []byte) error {
			v = string(b)
			return nil
		})
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return "", nil
	}
	return v, err
}

// Path returns the configured BadgerDB directory.
func (s *Store) Path() string { return s.path }

// HealthProbe verifies that storage can commit, read, and delete data. The
// probe uses a unique reserved key and always attempts cleanup.
func (s *Store) HealthProbe() error {
	sequence := healthProbeSequence.Add(1)
	key := []byte(fmt.Sprintf("%s%d:%d", prefixHealth, time.Now().UnixNano(), sequence))
	value := []byte("ok")
	if err := s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(key, value)
	}); err != nil {
		return fmt.Errorf("storage probe write: %w", err)
	}
	defer func() {
		_ = s.db.Update(func(txn *badger.Txn) error { return txn.Delete(key) })
	}()
	if err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		return item.Value(func(stored []byte) error {
			if !bytes.Equal(stored, value) {
				return errors.New("storage probe value mismatch")
			}
			return nil
		})
	}); err != nil {
		return fmt.Errorf("storage probe read: %w", err)
	}
	if err := s.db.Update(func(txn *badger.Txn) error { return txn.Delete(key) }); err != nil {
		return fmt.Errorf("storage probe cleanup: %w", err)
	}
	return nil
}

// Size returns the current LSM and value-log sizes in bytes.
func (s *Store) Size() int64 {
	lsm, vlog := s.db.Size()
	return lsm + vlog
}

// ---- Exchanges ----

// SaveExchange persists an exchange record.
func (s *Store) SaveExchange(e *ExchangeRecord) error {
	if err := s.checkFailpoint(FailpointSaveExchange); err != nil {
		return err
	}
	if !e.Durable {
		return nil
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		return txn.Set(exchangeKey(e.Name), b)
	})
}

// DeleteExchange removes an exchange record.
func (s *Store) DeleteExchange(name string) error {
	if err := s.checkFailpoint(FailpointDeleteExchange); err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Delete(exchangeKey(name)); err != nil {
			return err
		}
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := []byte(prefixBinding)
		var keys [][]byte
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			var binding BindingRecord
			if err := it.Item().Value(func(value []byte) error { return json.Unmarshal(value, &binding) }); err != nil {
				return err
			}
			if binding.Exchange == name {
				keys = append(keys, it.Item().KeyCopy(nil))
			}
		}
		for _, key := range keys {
			if err := txn.Delete(key); err != nil {
				return err
			}
		}
		return nil
	})
}

// LoadExchanges loads all durable exchanges.
func (s *Store) LoadExchanges() ([]*ExchangeRecord, error) {
	var out []*ExchangeRecord
	err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := []byte(prefixExchange)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			err := item.Value(func(b []byte) error {
				var e ExchangeRecord
				if err := json.Unmarshal(b, &e); err != nil {
					return err
				}
				out = append(out, &e)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// ---- Queues ----

// SaveQueue persists a queue record.
func (s *Store) SaveQueue(q *QueueRecord) error {
	if err := s.checkFailpoint(FailpointSaveQueue); err != nil {
		return err
	}
	if !q.Durable {
		return nil
	}
	b, err := json.Marshal(q)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		return txn.Set(queueKey(q.Name), b)
	})
}

// DeleteQueue removes a queue record along with its bindings, sequence counter, and index entries.
func (s *Store) DeleteQueue(name string) error {
	if err := s.checkFailpoint(FailpointDeleteQueue); err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()

	return s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		// 1. Delete queue definition & sequence counter
		if err := txn.Delete(queueKey(name)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if err := txn.Delete(seqKey(name)); err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}

		// 2. Delete all bindings targeting this queue
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		bPrefix := []byte(prefixBinding)
		var bindingsToDelete [][]byte
		for it.Seek(bPrefix); it.ValidForPrefix(bPrefix); it.Next() {
			key := string(it.Item().Key()[len(prefixBinding):])
			parts := strings.Split(key, "\x00")
			if len(parts) >= 2 && parts[1] == name {
				bindingsToDelete = append(bindingsToDelete, it.Item().KeyCopy(nil))
			}
		}
		for _, bKey := range bindingsToDelete {
			if err := txn.Delete(bKey); err != nil {
				return err
			}
		}

		// 3. Delete queue index entries and release message refcounts
		prefix := indexPrefix(name)
		var indexesToDelete [][]byte
		var msgIDs []uint64
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			var rec *IndexRecord
			if err := item.Value(func(value []byte) error { rec = decodeIndex(value); return nil }); err != nil {
				return err
			}
			indexesToDelete = append(indexesToDelete, item.KeyCopy(nil))
			msgIDs = append(msgIDs, rec.MsgID)
		}
		for _, iKey := range indexesToDelete {
			if err := txn.Delete(iKey); err != nil {
				return err
			}
		}
		for _, msgID := range msgIDs {
			if err := releaseMessageRef(txn, msgID); err != nil {
				return err
			}
		}
		return nil
	})
}

// LoadQueues loads all durable queues.
func (s *Store) LoadQueues() ([]*QueueRecord, error) {
	var out []*QueueRecord
	err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := []byte(prefixQueue)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			err := item.Value(func(b []byte) error {
				var q QueueRecord
				if err := json.Unmarshal(b, &q); err != nil {
					return err
				}
				out = append(out, &q)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// ---- Bindings ----

// SaveBinding persists a binding record.
func (s *Store) SaveBinding(b *BindingRecord) error {
	if err := s.checkFailpoint(FailpointSaveBinding); err != nil {
		return err
	}
	bb, err := json.Marshal(b)
	if err != nil {
		return err
	}
	key, err := bindingKey(b.Exchange, b.Queue, b.RoutingKey, b.Arguments)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		return txn.Set(key, bb)
	})
}

// DeleteBinding removes a binding record.
func (s *Store) DeleteBinding(exchange, queue, routingKey string, arguments Table) error {
	key, err := bindingKey(exchange, queue, routingKey, arguments)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		txn.Delete(key)
		return nil
	})
}

// LoadBindings loads all durable bindings.
func (s *Store) LoadBindings() ([]*BindingRecord, error) {
	var out []*BindingRecord
	err := s.db.View(func(txn *badger.Txn) error {
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		prefix := []byte(prefixBinding)
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			err := item.Value(func(b []byte) error {
				var bd BindingRecord
				if err := json.Unmarshal(b, &bd); err != nil {
					return err
				}
				out = append(out, &bd)
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// ---- Messages ----

// NextSeq atomically increments and returns the next sequence number for a queue.
func (s *Store) NextSeq(queue string) (uint64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var seq uint64
	err := s.db.Update(func(txn *badger.Txn) error {
		key := seqKey(queue)
		item, err := txn.Get(key)
		if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
			return err
		}
		if err == nil {
			if err := item.Value(func(b []byte) error {
				seq = binary.BigEndian.Uint64(b)
				return nil
			}); err != nil {
				return err
			}
		}
		seq++
		buf := make([]byte, 8)
		binary.BigEndian.PutUint64(buf, seq)
		return txn.Set(key, buf)
	})
	return seq, err
}

// PublishPersistent atomically stores a payload and all of its queue indexes.
func (s *Store) PublishPersistent(m *MessageRecord, queues []string) ([]QueueEntry, error) {
	if err := s.checkFailpoint(FailpointEnqueue); err != nil {
		return nil, err
	}
	if len(queues) == 0 {
		return nil, nil
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := qualification.Checkpoint("publish", m.MessageID, "before_commit"); err != nil {
		return nil, err
	}
	entries := make([]QueueEntry, 0, len(queues))
	err := s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		messageID, err := incrementUint64(txn, []byte(prefixMessageSeq))
		if err != nil {
			return err
		}
		m.ID = messageID
		m.RefCount = uint32(len(queues))
		encodedMessage, err := json.Marshal(m)
		if err != nil {
			return err
		}
		if err := txn.Set(messageKey(messageID), encodedMessage); err != nil {
			return err
		}
		now := time.Now().UnixMilli()
		for _, queue := range queues {
			seq, err := incrementUint64(txn, seqKey(queue))
			if err != nil {
				return err
			}
			index := &IndexRecord{MsgID: messageID, State: IndexReady, Seq: seq, EnqueuedAt: now}
			if err := txn.Set(indexKey(queue, seq), encodeIndex(index)); err != nil {
				return err
			}
			entries = append(entries, QueueEntry{Queue: queue, Index: index})
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	if err := qualification.Checkpoint("publish", m.MessageID, "after_commit"); err != nil {
		return nil, err
	}
	return entries, nil
}

// DeadLetter atomically removes one source queue reference and publishes a
// cloned message to all target queues. Cloning is required because x-death is
// specific to the source queue and the original payload may have other refs.
func (s *Store) DeadLetter(sourceQueue string, sourceSeq, sourceMsgID uint64, message *MessageRecord, targetQueues []string) ([]QueueEntry, error) {
	if len(targetQueues) == 0 {
		return nil, errors.New("storage: dead-letter has no target queues")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entries := make([]QueueEntry, 0, len(targetQueues))
	err := s.db.Update(func(txn *badger.Txn) error {
		sourceKey := indexKey(sourceQueue, sourceSeq)
		item, err := txn.Get(sourceKey)
		if err != nil {
			return err
		}
		var source *IndexRecord
		if err := item.Value(func(value []byte) error { source = decodeIndex(value); return nil }); err != nil {
			return err
		}
		if source.MsgID != sourceMsgID {
			return fmt.Errorf("message mismatch for %s/%d", sourceQueue, sourceSeq)
		}

		newID, err := incrementUint64(txn, []byte(prefixMessageSeq))
		if err != nil {
			return err
		}
		message.ID = newID
		message.RefCount = uint32(len(targetQueues))
		encoded, err := json.Marshal(message)
		if err != nil {
			return err
		}
		if err := txn.Set(messageKey(newID), encoded); err != nil {
			return err
		}
		now := time.Now().UnixMilli()
		for _, queue := range targetQueues {
			seq, err := incrementUint64(txn, seqKey(queue))
			if err != nil {
				return err
			}
			index := &IndexRecord{MsgID: newID, State: IndexReady, Seq: seq, EnqueuedAt: now}
			if err := txn.Set(indexKey(queue, seq), encodeIndex(index)); err != nil {
				return err
			}
			entries = append(entries, QueueEntry{Queue: queue, Index: index})
		}
		if err := txn.Delete(sourceKey); err != nil {
			return err
		}
		return releaseMessageRef(txn, sourceMsgID)
	})
	if err != nil {
		return nil, err
	}
	return entries, nil
}

// SaveMessage persists a message and its index entry in a single transaction.
func (s *Store) SaveMessage(m *MessageRecord, queue string, seq uint64) error {
	b, err := json.Marshal(m)
	if err != nil {
		return err
	}
	idx := encodeIndex(&IndexRecord{
		MsgID:      m.ID,
		State:      IndexReady,
		Seq:        seq,
		Deliveries: 0,
		EnqueuedAt: time.Now().UnixMilli(),
	})
	return s.db.Update(func(txn *badger.Txn) error {
		if err := txn.Set(messageKey(m.ID), b); err != nil {
			return err
		}
		return txn.Set(indexKey(queue, seq), idx)
	})
}

// SetIndexState updates the state of an index entry.
func (s *Store) SetIndexState(queue string, seq uint64, state IndexState, deliveries uint32) error {
	return s.db.Update(func(txn *badger.Txn) error {
		key := indexKey(queue, seq)
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		var rec IndexRecord
		if err := item.Value(func(b []byte) error {
			rec = *decodeIndex(b)
			return nil
		}); err != nil {
			return err
		}
		rec.State = state
		rec.Deliveries = deliveries
		return txn.Set(key, encodeIndex(&rec))
	})
}

// Requeue moves a delivered index back to ready with an injectable failure
// point used to verify broker bookkeeping rollback.
func (s *Store) Requeue(queue string, seq uint64, deliveries uint32) error {
	if err := s.checkFailpoint(FailpointNack); err != nil {
		return err
	}
	return s.SetIndexState(queue, seq, IndexReady, deliveries)
}

// DeleteMessage removes a message and its index entry.
func (s *Store) DeleteMessage(queue string, seq, msgID uint64) error {
	return s.Settle(queue, seq, msgID)
}

// Settle removes one queue index and releases its payload reference.
func (s *Store) Settle(queue string, seq, msgID uint64) error {
	if err := s.checkFailpoint(FailpointAck); err != nil {
		return err
	}
	identifier := fmt.Sprintf("%s:%d", queue, seq)
	if err := qualification.Checkpoint("ack", identifier, "before_commit"); err != nil {
		return err
	}
	err := s.db.Update(func(txn *badger.Txn) error {
		if err := s.checkFailpoint(FailpointTxCommit); err != nil {
			return err
		}
		key := indexKey(queue, seq)
		item, err := txn.Get(key)
		if err != nil {
			return err
		}
		var rec *IndexRecord
		if err := item.Value(func(value []byte) error { rec = decodeIndex(value); return nil }); err != nil {
			return err
		}
		if rec.MsgID != msgID {
			return fmt.Errorf("message mismatch for %s/%d", queue, seq)
		}
		if err := txn.Delete(key); err != nil {
			return err
		}
		return releaseMessageRef(txn, msgID)
	})
	if err != nil {
		return err
	}
	return qualification.Checkpoint("ack", identifier, "after_commit")
}

// LoadMessage loads a message by id.
func (s *Store) LoadMessage(id uint64) (*MessageRecord, error) {
	var m MessageRecord
	err := s.db.View(func(txn *badger.Txn) error {
		item, err := txn.Get(messageKey(id))
		if err != nil {
			return err
		}
		return item.Value(func(b []byte) error {
			return json.Unmarshal(b, &m)
		})
	})
	if errors.Is(err, badger.ErrKeyNotFound) {
		return nil, ErrNotFound
	}
	return &m, err
}

// QueueIndex returns all index entries for a queue, in sequence order.
func (s *Store) QueueIndex(queue string) ([]*IndexRecord, error) {
	var out []*IndexRecord
	err := s.db.View(func(txn *badger.Txn) error {
		prefix := indexPrefix(queue)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			err := item.Value(func(b []byte) error {
				out = append(out, decodeIndex(b))
				return nil
			})
			if err != nil {
				return err
			}
		}
		return nil
	})
	return out, err
}

// FirstReadyMessage finds the first ready index entry and its message.
func (s *Store) FirstReadyMessage(queue string) (*IndexRecord, *MessageRecord, error) {
	var idx *IndexRecord
	var msg *MessageRecord
	err := s.db.View(func(txn *badger.Txn) error {
		prefix := indexPrefix(queue)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			var rec IndexRecord
			if err := item.Value(func(b []byte) error {
				rec = *decodeIndex(b)
				return nil
			}); err != nil {
				return err
			}
			if rec.State == IndexReady {
				idx = &rec
				break
			}
		}
		if idx == nil {
			return ErrNotFound
		}
		mItem, err := txn.Get(messageKey(idx.MsgID))
		if err != nil {
			return err
		}
		var m MessageRecord
		if err := mItem.Value(func(b []byte) error {
			return json.Unmarshal(b, &m)
		}); err != nil {
			return err
		}
		msg = &m
		return nil
	})
	return idx, msg, err
}

// PurgeQueue removes all index entries and messages for a queue, returning count.
func (s *Store) PurgeQueue(queue string) (uint32, error) {
	var count uint32
	err := s.db.Update(func(txn *badger.Txn) error {
		prefix := indexPrefix(queue)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		var toDelete [][]byte
		var msgIDs []uint64
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := item.KeyCopy(nil)
			ready := false
			if err := item.Value(func(b []byte) error {
				rec := decodeIndex(b)
				if rec.State == IndexReady {
					msgIDs = append(msgIDs, rec.MsgID)
					ready = true
				}
				return nil
			}); err != nil {
				return err
			}
			if ready {
				toDelete = append(toDelete, key)
				count++
			}
		}
		for _, k := range toDelete {
			txn.Delete(k)
		}
		for _, id := range msgIDs {
			if err := releaseMessageRef(txn, id); err != nil {
				return err
			}
		}
		return nil
	})
	return count, err
}

func incrementUint64(txn *badger.Txn, key []byte) (uint64, error) {
	var value uint64
	item, err := txn.Get(key)
	if err != nil && !errors.Is(err, badger.ErrKeyNotFound) {
		return 0, err
	}
	if err == nil {
		if err := item.Value(func(raw []byte) error {
			if len(raw) != 8 {
				return fmt.Errorf("invalid counter %q", key)
			}
			value = binary.BigEndian.Uint64(raw)
			return nil
		}); err != nil {
			return 0, err
		}
	}
	value++
	return value, setUint64(txn, key, value)
}

func setUint64(txn *badger.Txn, key []byte, value uint64) error {
	var raw [8]byte
	binary.BigEndian.PutUint64(raw[:], value)
	return txn.Set(key, raw[:])
}

func releaseMessageRef(txn *badger.Txn, msgID uint64) error {
	key := messageKey(msgID)
	item, err := txn.Get(key)
	if err != nil {
		return err
	}
	var message MessageRecord
	if err := item.Value(func(value []byte) error { return json.Unmarshal(value, &message) }); err != nil {
		return err
	}
	if message.RefCount <= 1 {
		return txn.Delete(key)
	}
	message.RefCount--
	encoded, err := json.Marshal(&message)
	if err != nil {
		return err
	}
	return txn.Set(key, encoded)
}

// AllExchanges is a convenience wrapper used by management.
func (s *Store) AllExchanges() ([]*ExchangeRecord, error) { return s.LoadExchanges() }

// AllQueues is a convenience wrapper used by management.
func (s *Store) AllQueues() ([]*QueueRecord, error) { return s.LoadQueues() }

// AllBindings is a convenience wrapper used by management.
func (s *Store) AllBindings() ([]*BindingRecord, error) { return s.LoadBindings() }

// ---- key helpers ----

func exchangeKey(name string) []byte  { return []byte(prefixExchange + name) }
func queueKey(name string) []byte     { return []byte(prefixQueue + name) }
func seqKey(name string) []byte       { return []byte(prefixSeq + name) }
func messageKey(id uint64) []byte     { return []byte(prefixMessage + uintToString(id)) }
func indexPrefix(queue string) []byte { return []byte(prefixIndex + queue + ":") }
func indexKey(queue string, seq uint64) []byte {
	return []byte(prefixIndex + queue + ":" + uintToString(seq))
}
func bindingKey(exchange, queue, routingKey string, arguments Table) ([]byte, error) {
	encoded, err := amqp.EncodeTableStrict(amqp.Table(arguments))
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(encoded)
	key := []byte(prefixBinding + strings.Join([]string{exchange, queue, routingKey}, "\x00") + "\x00")
	return append(key, digest[:]...), nil
}

func uintToString(v uint64) string {
	var buf [20]byte
	binary.BigEndian.PutUint64(buf[:8], v)
	return string(buf[:8])
}

// ---- index encoding ----

// Index entries are encoded as fixed binary records for compactness.
// Layout: msgID(8) state(1) seq(8) deliveries(4) enqueuedAt(8) = 29 bytes.
func encodeIndex(r *IndexRecord) []byte {
	b := make([]byte, 29)
	binary.BigEndian.PutUint64(b[0:8], r.MsgID)
	b[8] = byte(r.State)
	binary.BigEndian.PutUint64(b[9:17], r.Seq)
	binary.BigEndian.PutUint32(b[17:21], r.Deliveries)
	binary.BigEndian.PutUint64(b[21:29], uint64(r.EnqueuedAt))
	return b
}

func decodeIndex(b []byte) *IndexRecord {
	if len(b) < 26 {
		return &IndexRecord{}
	}
	if len(b) >= 29 {
		return &IndexRecord{
			MsgID:      binary.BigEndian.Uint64(b[0:8]),
			State:      IndexState(b[8]),
			Seq:        binary.BigEndian.Uint64(b[9:17]),
			Deliveries: binary.BigEndian.Uint32(b[17:21]),
			EnqueuedAt: int64(binary.BigEndian.Uint64(b[21:29])),
		}
	}
	// Legacy records used a one-byte delivery counter.
	return &IndexRecord{
		MsgID:      binary.BigEndian.Uint64(b[0:8]),
		State:      IndexState(b[8]),
		Seq:        binary.BigEndian.Uint64(b[9:17]),
		Deliveries: uint32(b[17]),
		EnqueuedAt: int64(binary.BigEndian.Uint64(b[18:26])),
	}
}
