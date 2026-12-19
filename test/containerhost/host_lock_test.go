//go:build unix

package containerhost

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

// TestLockCloseReleasesWhileADescriptorCopyIsOpen covers a container start
// that forks while the host lock is held: until the child's exec closes its
// copy of the descriptor, the copy shares the open file description the lock
// belongs to. syscall.Dup makes that copy without a fork. Close must free the
// lock with the copy still open, so the next CLI invocation takes it.
func TestLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	h, err := New(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	held, err := h.Lock()
	if err != nil {
		t.Fatalf("Lock: %v", err)
	}
	child, err := syscall.Dup(int(held.Fd()))
	if err != nil {
		t.Fatalf("copying the lock's descriptor: %v", err)
	}
	defer syscall.Close(child) //nolint:errcheck // test cleanup
	if err := held.Close(); err != nil {
		t.Fatalf("closing the lock: %v", err)
	}
	// Lock waits for the lock, so the next taker tries without waiting: a
	// copy that kept the lock fails the test at once instead of hanging it.
	path := filepath.Join(h.Root, "lock")
	f, err := os.OpenFile(path, os.O_RDWR, 0)
	if err != nil {
		t.Fatal(err)
	}
	again, err := filelock.AcquireFile(f, filelock.Options{Mode: filelock.Exclusive, NonBlocking: true, Label: path})
	if err != nil {
		_ = f.Close()
		t.Fatalf("taking the host lock after Close, with a copy of its descriptor still open: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("closing the second lock: %v", err)
	}
}
