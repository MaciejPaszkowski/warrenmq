package storage

import (
	"errors"
	"reflect"
	"testing"

	"github.com/dgraph-io/badger/v4"
	"github.com/maciej/warrenmq/internal/amqp"
	versionpkg "github.com/maciej/warrenmq/internal/version"
)

func TestPersistentPublishReferenceCounting(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Body: []byte("payload")}, []string{"q1", "q2"})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 2 || entries[0].Index.MsgID != entries[1].Index.MsgID {
		t.Fatalf("unexpected entries: %#v", entries)
	}
	messageID := entries[0].Index.MsgID
	if err := store.Settle("q1", entries[0].Index.Seq, messageID); err != nil {
		t.Fatal(err)
	}
	message, err := store.LoadMessage(messageID)
	if err != nil {
		t.Fatal(err)
	}
	if message.RefCount != 1 {
		t.Fatalf("refcount = %d; want 1", message.RefCount)
	}
	if err := store.Settle("q2", entries[1].Index.Seq, messageID); err != nil {
		t.Fatal(err)
	}
	if _, err := store.LoadMessage(messageID); !errors.Is(err, ErrNotFound) {
		t.Fatalf("payload still exists: %v", err)
	}
}

func TestAMQPTablesSurviveStorageRestartWithoutTypeChanges(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	table := Table{
		"bytes": []byte{1, 2, 3},
		"time":  amqp.Timestamp(123),
		"array": []interface{}{int8(-1), uint32(2), amqp.Table{"nested": uint64(3)}},
	}
	if err := store.SaveQueue(&QueueRecord{Name: "typed", Durable: true, Arguments: table}); err != nil {
		t.Fatal(err)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Headers: table, Body: []byte("body")}, []string{"typed"})
	if err != nil {
		t.Fatal(err)
	}
	messageID := entries[0].Index.MsgID
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	queues, err := store.LoadQueues()
	if err != nil {
		t.Fatal(err)
	}
	if len(queues) != 1 || !reflect.DeepEqual(queues[0].Arguments, table) {
		t.Fatalf("queue arguments = %#v; want %#v", queues, table)
	}
	message, err := store.LoadMessage(messageID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(message.Headers, table) {
		t.Fatalf("headers = %#v; want %#v", message.Headers, table)
	}
}

func TestMessageIDSurvivesReopen(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	first, err := store.PublishPersistent(&MessageRecord{Body: []byte("first")}, []string{"q"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	second, err := store.PublishPersistent(&MessageRecord{Body: []byte("second")}, []string{"q"})
	if err != nil {
		t.Fatal(err)
	}
	if second[0].Index.MsgID <= first[0].Index.MsgID {
		t.Fatalf("message ID did not advance: %d then %d", first[0].Index.MsgID, second[0].Index.MsgID)
	}
}

func TestMigrateV1InitializesReferencesAndMessageSequence(t *testing.T) {
	dir := t.TempDir()
	store, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetVersion("0.1.0"); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveQueue(&QueueRecord{Name: "q", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveMessage(&MessageRecord{ID: 7, Body: []byte("legacy")}, "q", 1); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	store, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	legacy, err := store.LoadMessage(7)
	if err != nil {
		t.Fatal(err)
	}
	if legacy.RefCount != 1 {
		t.Fatalf("legacy refcount = %d; want 1", legacy.RefCount)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Body: []byte("new")}, []string{"q"})
	if err != nil {
		t.Fatal(err)
	}
	if entries[0].Index.MsgID <= 7 {
		t.Fatalf("migrated sequence did not advance: %d", entries[0].Index.MsgID)
	}
}

func TestPurgeDoesNotReuseQueueSequence(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	first, err := store.PublishPersistent(&MessageRecord{Body: []byte("inflight")}, []string{"q"})
	if err != nil {
		t.Fatal(err)
	}
	if err := store.SetIndexState("q", first[0].Index.Seq, IndexDelivered, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := store.PublishPersistent(&MessageRecord{Body: []byte("ready")}, []string{"q"}); err != nil {
		t.Fatal(err)
	}
	if purged, err := store.PurgeQueue("q"); err != nil || purged != 1 {
		t.Fatalf("purged = %d, err = %v", purged, err)
	}
	third, err := store.PublishPersistent(&MessageRecord{Body: []byte("next")}, []string{"q"})
	if err != nil {
		t.Fatal(err)
	}
	if third[0].Index.Seq != 3 {
		t.Fatalf("sequence = %d; want 3", third[0].Index.Seq)
	}
}

func TestDeadLetterAtomicallyClonesPayloadAndReleasesSourceRef(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Body: []byte("shared")}, []string{"q1", "q2"})
	if err != nil {
		t.Fatal(err)
	}
	originalID := entries[0].Index.MsgID
	clone, err := store.LoadMessage(originalID)
	if err != nil {
		t.Fatal(err)
	}
	clone.Headers = Table{"x-death": []interface{}{map[string]interface{}{"queue": "q1"}}}
	targets, err := store.DeadLetter("q1", entries[0].Index.Seq, originalID, clone, []string{"failed"})
	if err != nil {
		t.Fatal(err)
	}
	if len(targets) != 1 || targets[0].Index.MsgID == originalID {
		t.Fatalf("targets = %#v", targets)
	}
	original, err := store.LoadMessage(originalID)
	if err != nil || original.RefCount != 1 {
		t.Fatalf("original refcount = %v, err = %v", original, err)
	}
	dead, err := store.LoadMessage(targets[0].Index.MsgID)
	if err != nil || dead.RefCount != 1 {
		t.Fatalf("dead-letter clone = %v, err = %v", dead, err)
	}
	if source, _ := store.QueueIndex("q1"); len(source) != 0 {
		t.Fatalf("source indexes = %#v", source)
	}
}

func TestLegacySchemaUpgradesToCurrent(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.SetVersion("0.2.0"); err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	version, err := store.Version()
	if err != nil || version != versionpkg.Schema {
		t.Fatalf("version = %q, err = %v", version, err)
	}
}

func TestStorageInvariantChecker(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}

	// 1. Clean store should have 0 invariant violations
	violations, err := store.CheckInvariants()
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) != 0 {
		t.Fatalf("expected 0 violations on clean store, got: %v", violations)
	}

	// 2. Add queue, exchange, binding and persistent message
	if err := store.SaveQueue(&QueueRecord{Name: "q1", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveExchange(&ExchangeRecord{Name: "ex1", Type: "direct", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveBinding(&BindingRecord{Exchange: "ex1", Queue: "q1", RoutingKey: "k1"}); err != nil {
		t.Fatal(err)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Body: []byte("test")}, []string{"q1"})
	if err != nil {
		t.Fatal(err)
	}

	violations, err = store.CheckInvariants()
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) != 0 {
		t.Fatalf("expected 0 violations after valid setup, got: %v", violations)
	}

	// 3. Inject orphan binding referencing missing queue
	if err := store.SaveBinding(&BindingRecord{Exchange: "ex1", Queue: "nonexistent_q", RoutingKey: "k2"}); err != nil {
		t.Fatal(err)
	}
	violations, err = store.CheckInvariants()
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) == 0 {
		t.Fatal("expected violation for missing queue in binding, got 0")
	}

	// Settle the message
	if err := store.Settle("q1", entries[0].Index.Seq, entries[0].Index.MsgID); err != nil {
		t.Fatal(err)
	}
}

func TestStorageFailpointInjection(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()

	store.Failpoints.Inject(FailpointEnqueue, 1)

	_, err = store.PublishPersistent(&MessageRecord{Body: []byte("test")}, []string{"q1"})
	if !errors.Is(err, ErrFailpointInjected) {
		t.Fatalf("expected ErrFailpointInjected, got %v", err)
	}

	// Second attempt should succeed because count was 1
	_, err = store.PublishPersistent(&MessageRecord{Body: []byte("test")}, []string{"q1"})
	if err != nil {
		t.Fatalf("expected second publish to succeed, got %v", err)
	}
}

func TestTransactionalQueueDeletion(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}

	if err := store.SaveExchange(&ExchangeRecord{Name: "ex1", Type: "direct", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveQueue(&QueueRecord{Name: "q1", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveBinding(&BindingRecord{Exchange: "ex1", Queue: "q1", RoutingKey: "k1"}); err != nil {
		t.Fatal(err)
	}
	entries, err := store.PublishPersistent(&MessageRecord{Body: []byte("payload")}, []string{"q1"})
	if err != nil {
		t.Fatal(err)
	}

	// Delete queue transactionally
	if err := store.DeleteQueue("q1"); err != nil {
		t.Fatal(err)
	}

	// 1. Verify queue definition is gone
	queues, err := store.LoadQueues()
	if err != nil {
		t.Fatal(err)
	}
	if len(queues) != 0 {
		t.Fatalf("expected 0 queues, got %d", len(queues))
	}

	// 2. Verify binding is gone
	bindings, err := store.LoadBindings()
	if err != nil {
		t.Fatal(err)
	}
	if len(bindings) != 0 {
		t.Fatalf("expected 0 bindings, got %d", len(bindings))
	}

	// 3. Verify message payload is gone (refcount reached 0)
	_, err = store.LoadMessage(entries[0].Index.MsgID)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("expected ErrNotFound for deleted message payload, got %v", err)
	}

	// 4. Check zero invariant violations
	violations, err := store.CheckInvariants()
	if err != nil {
		t.Fatal(err)
	}
	if len(violations) != 0 {
		t.Fatalf("expected 0 violations after queue deletion, got %#v", violations)
	}
}

func TestHealthProbeDoesNotLeavePersistentKeys(t *testing.T) {
	store, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.HealthProbe(); err != nil {
		t.Fatal(err)
	}
	if err := store.db.View(func(txn *badger.Txn) error {
		iterator := txn.NewIterator(badger.DefaultIteratorOptions)
		defer iterator.Close()
		prefix := []byte(prefixHealth)
		iterator.Seek(prefix)
		if iterator.ValidForPrefix(prefix) {
			return errors.New("health probe key was not removed")
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
}
