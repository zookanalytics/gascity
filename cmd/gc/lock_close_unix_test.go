//go:build unix

package main

// A child this process forks holds a copy of each of its descriptors until its
// exec closes the copy, and the copy shares the open file description a flock
// belongs to. syscall.Dup makes that copy without a fork, so these tests hold it
// for as long as they need instead of racing a real child's exec.
import (
	"errors"
	"syscall"
	"testing"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

// closeReleasesWhileADescriptorCopyIsOpen takes a lock with acquire, copies its
// descriptor, closes the lock, and takes it again with the copy still open.
func closeReleasesWhileADescriptorCopyIsOpen(t *testing.T, acquire func() (*filelock.File, error)) {
	t.Helper()
	held, err := acquire()
	if err != nil {
		t.Fatalf("acquiring the lock: %v", err)
	}
	child, err := syscall.Dup(int(held.Fd()))
	if err != nil {
		t.Fatalf("copying the lock's descriptor: %v", err)
	}
	defer syscall.Close(child) //nolint:errcheck // test cleanup
	if err := held.Close(); err != nil {
		t.Fatalf("closing the lock: %v", err)
	}
	again, err := acquire()
	if err != nil {
		t.Fatalf("acquiring the lock after Close, with a copy of its descriptor still open: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("closing the second lock: %v", err)
	}
}

// A writing storage verb run twice in one busy process: its second run must
// find the controller lock its first run released, even while a child forked
// meanwhile still holds a copy of the descriptor.
func TestControllerLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	cityPath := recoveryCityPath(t)
	closeReleasesWhileADescriptorCopyIsOpen(t, func() (*filelock.File, error) { return acquireControllerLock(cityPath) })
}

func TestSupervisorLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	t.Setenv("GC_HOME", t.TempDir())
	t.Setenv("XDG_RUNTIME_DIR", t.TempDir())
	closeReleasesWhileADescriptorCopyIsOpen(t, acquireSupervisorLock)
}

func TestSnapshotDirLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	to := t.TempDir()
	closeReleasesWhileADescriptorCopyIsOpen(t, func() (*filelock.File, error) { return lockSnapshotDir(to) })
}

// A managed Dolt start or recovery that forks while it holds the lifecycle
// lock: the next lifecycle operation must find the lock its holder released.
func TestManagedDoltLifecycleLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	cityPath := recoveryCityPath(t)
	closeReleasesWhileADescriptorCopyIsOpen(t, func() (*filelock.File, error) {
		lockFile, _, err := openManagedDoltLifecycleLock(cityPath)
		if err != nil {
			return nil, err
		}
		held, err := tryManagedDoltLifecycleLock(lockFile)
		if err == nil && held == nil {
			err = errors.New("the managed dolt lifecycle lock is busy")
		}
		if err != nil {
			return nil, errors.Join(err, lockFile.Close())
		}
		return held, nil
	})
}
