package storage

import (
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync"

	"github.com/dgraph-io/badger/v4"
)

// Failpoint represents a target storage operation for failure injection.
type Failpoint string

const (
	FailpointNone           Failpoint = ""
	FailpointSaveExchange   Failpoint = "save_exchange"
	FailpointSaveQueue      Failpoint = "save_queue"
	FailpointSaveBinding    Failpoint = "save_binding"
	FailpointEnqueue        Failpoint = "enqueue"
	FailpointAck            Failpoint = "ack"
	FailpointNack           Failpoint = "nack"
	FailpointDeleteQueue    Failpoint = "delete_queue"
	FailpointDeleteExchange Failpoint = "delete_exchange"
	FailpointTxCommit       Failpoint = "tx_commit"
)

// ErrFailpointInjected is returned when a storage operation fails due to failpoint injection.
var ErrFailpointInjected = errors.New("storage: failpoint injected failure")

// FailpointController manages storage failpoint states safely across goroutines.
type FailpointController struct {
	mu     sync.RWMutex
	active map[Failpoint]int // count of times to fail (0 or negative means infinite until cleared)
}

func NewFailpointController() *FailpointController {
	return &FailpointController{
		active: make(map[Failpoint]int),
	}
}

// Inject configures a failpoint to trigger `count` times. If count <= 0, it triggers indefinitely.
func (fc *FailpointController) Inject(fp Failpoint, count int) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if count == 0 {
		count = -1 // Indefinite
	}
	fc.active[fp] = count
}

// Clear removes a specific failpoint or all failpoints if fp is FailpointNone.
func (fc *FailpointController) Clear(fp Failpoint) {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	if fp == FailpointNone {
		fc.active = make(map[Failpoint]int)
	} else {
		delete(fc.active, fp)
	}
}

// Check evaluates if a failpoint is active and should return an error.
func (fc *FailpointController) Check(fp Failpoint) error {
	fc.mu.Lock()
	defer fc.mu.Unlock()
	count, ok := fc.active[fp]
	if !ok {
		return nil
	}
	if count > 0 {
		count--
		if count == 0 {
			delete(fc.active, fp)
		} else {
			fc.active[fp] = count
		}
	}
	return fmt.Errorf("%w: %s", ErrFailpointInjected, fp)
}

// InvariantViolation records a single broken storage invariant.
type InvariantViolation struct {
	Category string
	Details  string
}

func (v InvariantViolation) String() string {
	return fmt.Sprintf("[%s] %s", v.Category, v.Details)
}

// InvariantChecker performs read-only invariant checks against a BadgerDB database or Store.
type InvariantChecker struct {
	db *badger.DB
}

func NewInvariantChecker(db *badger.DB) *InvariantChecker {
	return &InvariantChecker{db: db}
}

// CheckAll verifies all storage invariants:
// 1. Every persistent queue index references an existing durable queue and message payload.
// 2. Every message refcount equals the number of persistent indexes referencing it.
// 3. Every persistent binding has existing durable endpoints.
func (ic *InvariantChecker) CheckAll() ([]InvariantViolation, error) {
	var violations []InvariantViolation

	err := ic.db.View(func(txn *badger.Txn) error {
		// Collect existing durable queues and exchanges
		durableQueues := make(map[string]bool)
		durableExchanges := make(map[string]bool)
		durableExchanges[""] = true // Default exchange is always valid

		// 1. Scan queues
		it := txn.NewIterator(badger.DefaultIteratorOptions)
		defer it.Close()

		qPrefix := []byte(prefixQueue)
		for it.Seek(qPrefix); it.ValidForPrefix(qPrefix); it.Next() {
			qName := string(it.Item().Key()[len(prefixQueue):])
			durableQueues[qName] = true
		}

		// 2. Scan exchanges
		xPrefix := []byte(prefixExchange)
		for it.Seek(xPrefix); it.ValidForPrefix(xPrefix); it.Next() {
			xName := string(it.Item().Key()[len(prefixExchange):])
			durableExchanges[xName] = true
		}

		// 3. Scan bindings and verify endpoints exist
		bPrefix := []byte(prefixBinding)
		for it.Seek(bPrefix); it.ValidForPrefix(bPrefix); it.Next() {
			key := string(it.Item().Key()[len(prefixBinding):])
			parts := strings.Split(key, "\x00")
			if len(parts) >= 2 {
				ex := parts[0]
				q := parts[1]
				if !durableExchanges[ex] {
					violations = append(violations, InvariantViolation{
						Category: "BINDING_ENDPOINT_MISSING",
						Details:  fmt.Sprintf("Binding key %q references non-existent durable exchange %q", key, ex),
					})
				}
				if !durableQueues[q] {
					violations = append(violations, InvariantViolation{
						Category: "BINDING_ENDPOINT_MISSING",
						Details:  fmt.Sprintf("Binding key %q references non-existent durable queue %q", key, q),
					})
				}
			}
		}

		// 4. Scan message index entries and track refcounts & queue references
		actualRefCounts := make(map[uint64]uint32)
		indexPrefixBytes := []byte(prefixIndex)
		for it.Seek(indexPrefixBytes); it.ValidForPrefix(indexPrefixBytes); it.Next() {
			keyStr := string(it.Item().Key())
			// Key layout: i:<queue>:<seq>
			trimmed := strings.TrimPrefix(keyStr, prefixIndex)
			lastColon := strings.LastIndex(trimmed, ":")
			if lastColon <= 0 {
				violations = append(violations, InvariantViolation{
					Category: "INDEX_KEY_MALFORMED",
					Details:  fmt.Sprintf("Index key %q is malformed", keyStr),
				})
				continue
			}
			qName := trimmed[:lastColon]

			// Check that queue exists
			if !durableQueues[qName] {
				violations = append(violations, InvariantViolation{
					Category: "INDEX_QUEUE_MISSING",
					Details:  fmt.Sprintf("Index key %q references non-existent durable queue %q", keyStr, qName),
				})
			}

			// Decode index record
			var rec *IndexRecord
			if err := it.Item().Value(func(val []byte) error {
				rec = decodeIndex(val)
				return nil
			}); err != nil {
				violations = append(violations, InvariantViolation{
					Category: "INDEX_DECODE_ERROR",
					Details:  fmt.Sprintf("Index key %q failed to decode: %v", keyStr, err),
				})
				continue
			}

			// Check that message payload exists
			msgKey := messageKey(rec.MsgID)
			if _, err := txn.Get(msgKey); err != nil {
				if errors.Is(err, badger.ErrKeyNotFound) {
					violations = append(violations, InvariantViolation{
						Category: "INDEX_MESSAGE_MISSING",
						Details:  fmt.Sprintf("Index key %q references missing message ID %d", keyStr, rec.MsgID),
					})
				} else {
					return err
				}
			}

			actualRefCounts[rec.MsgID]++
		}

		// 5. Scan messages and verify stored RefCount matches actualRefCounts
		mPrefixBytes := []byte(prefixMessage)
		for it.Seek(mPrefixBytes); it.ValidForPrefix(mPrefixBytes); it.Next() {
			var msg MessageRecord
			if err := it.Item().Value(func(val []byte) error {
				return json.Unmarshal(val, &msg)
			}); err != nil {
				violations = append(violations, InvariantViolation{
					Category: "MESSAGE_DECODE_ERROR",
					Details:  fmt.Sprintf("Message key %q failed to unmarshal: %v", string(it.Item().Key()), err),
				})
				continue
			}

			expectedRef := actualRefCounts[msg.ID]
			if msg.RefCount != expectedRef {
				violations = append(violations, InvariantViolation{
					Category: "REFCOUNT_MISMATCH",
					Details:  fmt.Sprintf("Message ID %d stored RefCount is %d, but actual index references count is %d", msg.ID, msg.RefCount, expectedRef),
				})
			}
		}

		return nil
	})

	return violations, err
}

// CheckInvariants is a convenience method on Store.
func (s *Store) CheckInvariants() ([]InvariantViolation, error) {
	ic := NewInvariantChecker(s.db)
	return ic.CheckAll()
}
