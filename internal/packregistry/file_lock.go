package packregistry

import (
	"fmt"
	"os"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

// withExclusiveFileLock runs fn while holding the exclusive lock on lockFile,
// waiting for whoever holds it, and closes lockFile when it returns.
func withExclusiveFileLock(lockFile *os.File, label string, fn func() error) error {
	held, err := filelock.AcquireFile(lockFile, filelock.Options{Mode: filelock.Exclusive, Label: lockFile.Name()})
	if err != nil {
		lockFile.Close() //nolint:errcheck
		return fmt.Errorf("acquiring %s: %w", label, err)
	}
	defer held.Close() //nolint:errcheck
	return fn()
}
