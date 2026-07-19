// Package storage provides a BadgerDB-backed persistence layer for the broker.
package storage

import (
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/dgraph-io/badger/v4"
	"github.com/dgraph-io/badger/v4/options"
)

// Prefixes for keys stored in BadgerDB.
const (
	prefixExchange = "x:"
	prefixQueue    = "q:"
	prefixBinding  = "b:"
	prefixMessage  = "m:"
	prefixIndex    = "i:"
	prefixSeq      = "s:"
	prefixVersion  = "v:version"
)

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
	Exchange  string `json:"exchange"`
	Queue     string `json:"queue"`
	RoutingKey string `json:"routing_key"`
	Arguments Table  `json:"arguments"`
}

// MessageRecord stores a persistent message body + properties.
type MessageRecord struct {
	ID            uint64 `json:"id"`
	Body          []byte `json:"body"`
	ContentType   string `json:"content_type"`
	ContentEncoding string `json:"content_encoding"`
	Headers       Table  `json:"headers"`
	DeliveryMode  uint8  `json:"delivery_mode"`
	Priority      uint8  `json:"priority"`
	CorrelationID string `json:"correlation_id"`
	ReplyTo       string `json:"reply_to"`
	Expiration    string `json:"expiration"`
	MessageID     string `json:"message_id"`
	Timestamp     int64  `json:"timestamp"`
	Type          string `json:"type"`
	UserID        string `json:"user_id"`
	AppID         string `json:"app_id"`
	Exchange      string `json:"exchange"`
	RoutingKey    string `json:"routing_key"`
	CreatedAt     int64  `json:"created_at"`
}

// Table is a JSON-friendly alias for an AMQP field table.
type Table map[string]interface{}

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
	Deliveries uint8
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

// ErrNotFound is returned when a key does not exist.
var ErrNotFound = errors.New("storage: not found")

// Store wraps a BadgerDB instance with high-level broker operations.
type Store struct {
	db    *badger.DB
	mu    sync.Mutex
	stopc chan struct{}
}

// Open creates or opens a BadgerDB store at path.
func Open(path string) (*Store, error) {
	opts := badger.DefaultOptions(path).
		WithLogger(nil).
		WithCompression(options.None).
		WithSyncWrites(false).
		WithValueLogFileSize(64 << 20)
	db, err := badger.Open(opts)
	if err != nil {
		return nil, fmt.Errorf("open badger: %w", err)
	}
	s := &Store{db: db, stopc: make(chan struct{})}
	go s.gcLoop()
	return s, nil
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

// ---- Exchanges ----

// SaveExchange persists an exchange record.
func (s *Store) SaveExchange(e *ExchangeRecord) error {
	if !e.Durable {
		return nil
	}
	b, err := json.Marshal(e)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(exchangeKey(e.Name), b)
	})
}

// DeleteExchange removes an exchange record.
func (s *Store) DeleteExchange(name string) error {
	return s.db.Update(func(txn *badger.Txn) error {
		txn.Delete(exchangeKey(name))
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
	if !q.Durable {
		return nil
	}
	b, err := json.Marshal(q)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(queueKey(q.Name), b)
	})
}

// DeleteQueue removes a queue record along with its index entries.
func (s *Store) DeleteQueue(name string) error {
	return s.db.Update(func(txn *badger.Txn) error {
		txn.Delete(queueKey(name))
		txn.Delete(seqKey(name))
		prefix := indexPrefix(name)
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			txn.Delete(it.Item().KeyCopy(nil))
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
	bb, err := json.Marshal(b)
	if err != nil {
		return err
	}
	return s.db.Update(func(txn *badger.Txn) error {
		return txn.Set(bindingKey(b.Exchange, b.Queue, b.RoutingKey), bb)
	})
}

// DeleteBinding removes a binding record.
func (s *Store) DeleteBinding(exchange, queue, routingKey string) error {
	return s.db.Update(func(txn *badger.Txn) error {
		txn.Delete(bindingKey(exchange, queue, routingKey))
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
func (s *Store) SetIndexState(queue string, seq uint64, state IndexState, deliveries uint8) error {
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

// DeleteMessage removes a message and its index entry.
func (s *Store) DeleteMessage(queue string, seq, msgID uint64) error {
	return s.db.Update(func(txn *badger.Txn) error {
		txn.Delete(messageKey(msgID))
		txn.Delete(indexKey(queue, seq))
		return nil
	})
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
		var msgsToDelete [][]byte
		for it.Seek(prefix); it.ValidForPrefix(prefix); it.Next() {
			item := it.Item()
			key := item.KeyCopy(nil)
			if err := item.Value(func(b []byte) error {
				rec := decodeIndex(b)
				msgsToDelete = append(msgsToDelete, messageKey(rec.MsgID))
				return nil
			}); err != nil {
				return err
			}
			toDelete = append(toDelete, key)
			count++
		}
		for _, k := range toDelete {
			txn.Delete(k)
		}
		for _, k := range msgsToDelete {
			txn.Delete(k)
		}
		// reset sequence
		txn.Delete(seqKey(queue))
		return nil
	})
	return count, err
}

// AllExchanges is a convenience wrapper used by management.
func (s *Store) AllExchanges() ([]*ExchangeRecord, error) { return s.LoadExchanges() }

// AllQueues is a convenience wrapper used by management.
func (s *Store) AllQueues() ([]*QueueRecord, error) { return s.LoadQueues() }

// AllBindings is a convenience wrapper used by management.
func (s *Store) AllBindings() ([]*BindingRecord, error) { return s.LoadBindings() }

// ---- key helpers ----

func exchangeKey(name string) []byte { return []byte(prefixExchange + name) }
func queueKey(name string) []byte    { return []byte(prefixQueue + name) }
func seqKey(name string) []byte      { return []byte(prefixSeq + name) }
func messageKey(id uint64) []byte     { return []byte(prefixMessage + uintToString(id)) }
func indexPrefix(queue string) []byte { return []byte(prefixIndex + queue + ":") }
func indexKey(queue string, seq uint64) []byte {
	return []byte(prefixIndex + queue + ":" + uintToString(seq))
}
func bindingKey(exchange, queue, routingKey string) []byte {
	return []byte(prefixBinding + strings.Join([]string{exchange, queue, routingKey}, "\x00"))
}

func uintToString(v uint64) string {
	var buf [20]byte
	binary.BigEndian.PutUint64(buf[:8], v)
	return string(buf[:8])
}

// ---- index encoding ----

// Index entries are encoded as fixed binary records for compactness.
// Layout: msgID(8) state(1) seq(8) deliveries(1) enqueuedAt(8)  = 26 bytes
func encodeIndex(r *IndexRecord) []byte {
	b := make([]byte, 26)
	binary.BigEndian.PutUint64(b[0:8], r.MsgID)
	b[8] = byte(r.State)
	binary.BigEndian.PutUint64(b[9:17], r.Seq)
	b[17] = r.Deliveries
	binary.BigEndian.PutUint64(b[18:26], uint64(r.EnqueuedAt))
	return b
}

func decodeIndex(b []byte) *IndexRecord {
	if len(b) < 26 {
		return &IndexRecord{}
	}
	return &IndexRecord{
		MsgID:      binary.BigEndian.Uint64(b[0:8]),
		State:      IndexState(b[8]),
		Seq:        binary.BigEndian.Uint64(b[9:17]),
		Deliveries: b[17],
		EnqueuedAt: int64(binary.BigEndian.Uint64(b[18:26])),
	}
}
