//go:build !windows

package filelock

import (
	"errors"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestFileCloseReleasesWhileADescriptorCopyIsOpen covers a child forked while
// the lock is held: until its exec closes its copy of the descriptor, the copy
// shares the open file description the lock belongs to. syscall.Dup makes that
// copy without a fork. A File's Close must free the lock with the copy still
// open, so the next acquire takes it.
func TestFileCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "owner.lock")
	acquire := func() (*File, error) {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0o600)
		if err != nil {
			return nil, err
		}
		held, err := AcquireFile(f, Options{Mode: Exclusive, NonBlocking: true, Label: path})
		if err != nil {
			return nil, errors.Join(err, f.Close())
		}
		return held, nil
	}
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

// TestAcquireAdvisoryFileExcludesADataFileLocker covers a process that locks
// only the data file itself. AcquireAdvisoryFile must still wait for it, and
// must not keep the sidecar when it gives up.
func TestAcquireAdvisoryFileExcludesADataFileLocker(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	other, err := Acquire(openAppend(t, path), Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if err != nil {
		t.Fatalf("locking the data file: %v", err)
	}
	writer := openAppend(t, path)

	contended, err := AcquireAdvisoryFile(writer, path, Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if !errors.Is(err, ErrBusy) {
		if contended != nil {
			_ = contended.Release()
		}
		t.Fatalf("AcquireAdvisoryFile while the data file is locked: err = %v, want %v", err, ErrBusy)
	}
	sidecar, err := acquireSidecar(path, Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if err != nil {
		t.Fatalf("the sidecar is still held after AcquireAdvisoryFile gave up: %v", err)
	}
	if err := sidecar.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}

	if err := other.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
	lock, err := AcquireAdvisoryFile(writer, path, Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if err != nil {
		t.Fatalf("AcquireAdvisoryFile after the data file is unlocked: %v", err)
	}
	if err := lock.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
}
