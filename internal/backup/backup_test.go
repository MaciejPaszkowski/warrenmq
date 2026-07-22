package backup

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/maciej/warrenmq/internal/storage"
)

func TestCreateVerifyAndRestore(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "data")
	store, err := storage.Open(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	if err := store.SaveQueue(&storage.QueueRecord{Name: "tasks", Durable: true}); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}

	archive := filepath.Join(root, "backup.tar.gz")
	if err := Create(data, archive); err != nil {
		t.Fatal(err)
	}
	if err := Verify(archive); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "restored")
	if err := os.Mkdir(target, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := Restore(archive, target); err != nil {
		t.Fatal(err)
	}
	restored, err := storage.Open(target)
	if err != nil {
		t.Fatal(err)
	}
	defer restored.Close()
	queues, err := restored.LoadQueues()
	if err != nil {
		t.Fatal(err)
	}
	if len(queues) != 1 || queues[0].Name != "tasks" {
		t.Fatalf("restored queues = %#v", queues)
	}
}

func TestCreateRejectsLiveDatabaseAndExistingOutput(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "data")
	store, err := storage.Open(data)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(root, "backup.tar.gz")
	if err := Create(data, archive); err == nil {
		t.Fatal("backup of a live database succeeded")
	}
	if err := os.WriteFile(archive, []byte("existing"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Create(data, archive); err == nil {
		t.Fatal("backup overwrote an existing output")
	}
}

func TestVerifyRejectsCorruptionAndRestoreRejectsNonEmptyTarget(t *testing.T) {
	root := t.TempDir()
	data := filepath.Join(root, "data")
	store, err := storage.Open(data)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.EnsureSchema(); err != nil {
		t.Fatal(err)
	}
	if err := store.Close(); err != nil {
		t.Fatal(err)
	}
	archive := filepath.Join(root, "backup.tar.gz")
	if err := Create(data, archive); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "target")
	if err := os.Mkdir(target, 0o750); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(target, "keep"), []byte("user data"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Restore(archive, target); err == nil {
		t.Fatal("restore into a non-empty target succeeded")
	}
	if _, err := os.Stat(filepath.Join(target, "keep")); err != nil {
		t.Fatal("restore changed the non-empty target")
	}
	contents, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	contents[len(contents)/2] ^= 0xff
	corrupt := filepath.Join(root, "corrupt.tar.gz")
	if err := os.WriteFile(corrupt, contents, 0o600); err != nil {
		t.Fatal(err)
	}
	if err := Verify(corrupt); err == nil {
		t.Fatal("corrupt archive verified successfully")
	}
}
