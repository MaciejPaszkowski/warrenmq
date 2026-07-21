package storage

import (
	"errors"
	"testing"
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
