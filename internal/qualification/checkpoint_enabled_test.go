//go:build qualification

package qualification

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestCheckpointBlocksUntilReleased(t *testing.T) {
	directory := t.TempDir()
	t.Setenv("WARRENMQ_QUALIFICATION_CHECKPOINT_DIR", directory)
	base := filepath.Join(directory, "publish.message-1.before_commit")
	if err := os.WriteFile(base+".enabled", []byte("enabled\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() { result <- Checkpoint("publish", "message-1", "before_commit") }()
	deadline := time.Now().Add(2 * time.Second)
	for {
		if _, err := os.Stat(base + ".reached"); err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("checkpoint did not report that it was reached")
		}
		time.Sleep(10 * time.Millisecond)
	}
	select {
	case err := <-result:
		t.Fatalf("checkpoint returned before release: %v", err)
	default:
	}
	if err := os.WriteFile(base+".release", []byte("release\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-result:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("checkpoint did not return after release")
	}
}
