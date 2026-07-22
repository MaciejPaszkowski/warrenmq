//go:build qualification

package qualification

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"
)

// Checkpoint exposes a file-controlled pause only in qualification builds.
// A test enables <operation>.<identifier>.<phase>.enabled, waits for .reached,
// and creates .release to allow the storage operation to continue.
func Checkpoint(operation, identifier, phase string) error {
	directory := os.Getenv("WARRENMQ_QUALIFICATION_CHECKPOINT_DIR")
	if directory == "" {
		return nil
	}
	name := strings.Join([]string{safePart(operation), safePart(identifier), safePart(phase)}, ".")
	if name == ".." {
		return errors.New("qualification checkpoint requires an identifier")
	}
	enabled := filepath.Join(directory, name+".enabled")
	if _, err := os.Stat(enabled); errors.Is(err, os.ErrNotExist) {
		return nil
	} else if err != nil {
		return err
	}
	if err := os.MkdirAll(directory, 0o750); err != nil {
		return err
	}
	reached := filepath.Join(directory, name+".reached")
	marker, err := os.OpenFile(reached, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o640)
	if err != nil {
		return err
	}
	if _, err := marker.WriteString("reached\n"); err != nil {
		_ = marker.Close()
		return err
	}
	if err := marker.Sync(); err != nil {
		_ = marker.Close()
		return err
	}
	if err := marker.Close(); err != nil {
		return err
	}
	release := filepath.Join(directory, name+".release")
	deadline := time.Now().Add(4 * time.Minute)
	for {
		if _, err := os.Stat(release); err == nil {
			return nil
		} else if !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("qualification checkpoint %q was not released", name)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func safePart(value string) string {
	if value == "" {
		return "anonymous"
	}
	var builder strings.Builder
	for _, character := range value {
		if character <= 127 && ((character >= 'a' && character <= 'z') ||
			(character >= 'A' && character <= 'Z') ||
			(character >= '0' && character <= '9') || strings.ContainsRune("_:-", character)) {
			builder.WriteRune(character)
		} else {
			builder.WriteByte('_')
		}
	}
	return builder.String()
}
