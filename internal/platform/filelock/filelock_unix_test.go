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

// interruptFirstAcquire makes the next acquire's flock(2) fail with EINTR, as
// a signal that arrives during a blocking wait does, and calls through to the
// real flock after that. It reports how many acquires it interrupted.
func interruptFirstAcquire(t *testing.T) *int {
	t.Helper()
	interrupted := 0
	kernel := flock
	flock = func(fd, how int) error {
		if how&syscall.LOCK_UN == 0 && interrupted == 0 {
			interrupted++
			return syscall.EINTR
		}
		return kernel(fd, how)
	}
	t.Cleanup(func() { flock = kernel })
	return &interrupted
}

// TestBlockingAcquireRetriesAWaitASignalInterrupts covers a signal that
// arrives while a blocking acquire waits: flock(2) returns EINTR without the
// lock, and the wait must start again rather than fail.
func TestBlockingAcquireRetriesAWaitASignalInterrupts(t *testing.T) {
	path := filepath.Join(t.TempDir(), "fence.lock")
	interrupted := interruptFirstAcquire(t)
	held, err := AcquireFile(openAppend(t, path), Options{Mode: Exclusive, Label: path})
	if err != nil {
		t.Fatalf("blocking AcquireFile after an interrupted wait: %v", err)
	}
	if *interrupted != 1 {
		t.Fatalf("interrupted acquires = %d, want 1", *interrupted)
	}
	contended, err := Acquire(openAppend(t, path), Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if !errors.Is(err, ErrBusy) {
		if contended != nil {
			_ = contended.Release()
		}
		t.Fatalf("acquiring the lock the retried wait took: err = %v, want %v", err, ErrBusy)
	}
	if err := held.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
}

// TestNonBlockingAcquireReportsAnInterruptedAttempt pins that only a blocking
// wait retries: a nonblocking attempt that flock(2) ends with EINTR returns
// EINTR, so its caller decides whether to try again.
func TestNonBlockingAcquireReportsAnInterruptedAttempt(t *testing.T) {
	path := filepath.Join(t.TempDir(), "dir.lock")
	interruptFirstAcquire(t)
	lock, err := Acquire(openAppend(t, path), Options{Mode: Exclusive, NonBlocking: true, Label: path})
	if !errors.Is(err, syscall.EINTR) {
		if lock != nil {
			_ = lock.Release()
		}
		t.Fatalf("nonblocking Acquire interrupted by a signal: err = %v, want %v", err, syscall.EINTR)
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
