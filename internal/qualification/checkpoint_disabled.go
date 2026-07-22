//go:build !qualification

package qualification

// Checkpoint is compiled as a no-op in production binaries.
func Checkpoint(operation, identifier, phase string) error {
	return nil
}
