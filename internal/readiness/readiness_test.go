package readiness

import (
	"errors"
	"testing"
)

func TestStateRequiresEveryDependencyAndRejectsShutdown(t *testing.T) {
	state := New()
	state.MarkSchema(true)
	state.MarkRecovery(true)
	state.MarkListener(true)
	if state.Snapshot().Ready() {
		t.Fatal("state became ready before storage probe succeeded")
	}
	state.MarkStorage(nil)
	if !state.Snapshot().Ready() {
		t.Fatal("state did not become ready after all dependencies succeeded")
	}
	state.MarkStorage(errors.New("disk unavailable"))
	if state.Snapshot().Ready() || state.Snapshot().Error == "" {
		t.Fatal("failed storage probe did not remove readiness")
	}
	state.MarkStorage(nil)
	state.MarkShutdown()
	if state.Snapshot().Ready() {
		t.Fatal("state became ready during shutdown")
	}
}
