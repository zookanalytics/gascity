// Package filelock takes advisory kernel file locks, shared or exclusive,
// with nonblocking, timeout, and sidecar-file variants.
//
// A lock on a file that is only a lock, held as one value from take to
// release, is taken with [AcquireFile]: the [File] it returns is the held
// lock, and its Close is the release. [Acquire] returns the lock apart from
// its file, for a caller that must keep the file: one that reads or writes
// the locked file, one whose lock lives longer or shorter than its open file,
// or one that releases in steps of its own. Such a caller releases the lock
// before it closes the file, for the reason [File] gives.
//
// These locks are not held as a [File]:
//   - internal/session's runtime lease (runtime_lease_unix.go,
//     runtime_lease_windows.go) reads and writes its locked file.
//   - internal/events' NUL-tail repair (rotation.go) truncates its locked
//     file.
//   - internal/events' sidecar lock and data-file lock (recorder.go) are taken
//     again for each append, on files that stay open between them.
//   - internal/beads' sequence-floor directory lock
//     (sqlite_sequence_floor_lock.go) releases in steps its tests observe.
//   - test/tmuxtest's HoldAliveSentinel is held for the life of its process.
//   - internal/storebinding/sqlite's writer reservation holds fcntl OFD
//     byte-range locks, which this package does not take.
//   - internal/productmetrics (lock_unix.go) locks a descriptor it opened
//     behind no-follow checks, and its design restricts what the package
//     may import.
//   - internal/connect/tokenrender (write.go) locks directories in device and
//     inode order under a time budget, through [Acquire].
//   - internal/storebinding's migration guard (migration_guard_unix.go) pins
//     its directory's identity and refuses its release while claims are live.
package filelock

import (
	"errors"
	"fmt"
	"os"
	"time"
)

// Mode selects the lock sharing mode.
type Mode int

// Lock modes: Shared admits other shared holders; Exclusive admits none.
const (
	Shared Mode = iota
	Exclusive
)

// ErrBusy identifies a contended nonblocking lock acquisition.
var ErrBusy = errors.New("file lock busy")

// Options configures file lock acquisition.
type Options struct {
	Mode        Mode
	NonBlocking bool
	Timeout     time.Duration
	RetryEvery  time.Duration
	Label       string
}

func (o Options) retryEvery() time.Duration {
	if o.RetryEvery > 0 {
		return o.RetryEvery
	}
	return 10 * time.Millisecond
}

func (o Options) label() string {
	if o.Label != "" {
		return o.Label
	}
	return "file"
}

// Lock is a kernel-held file lock. Release must be called when the protected
// critical section ends.
type Lock struct {
	f        *os.File
	release  func() error
	released bool
}

// Acquire takes a kernel file lock on f.
func Acquire(f *os.File, opts Options) (*Lock, error) {
	if f == nil {
		return nil, fmt.Errorf("locking %s: nil file", opts.label())
	}
	if opts.Timeout > 0 {
		deadline := time.Now().Add(opts.Timeout)
		for {
			lock, err := tryAcquire(f, opts, true)
			if err == nil {
				return lock, nil
			}
			if !errors.Is(err, ErrBusy) {
				return nil, err
			}
			remaining := time.Until(deadline)
			if remaining <= 0 {
				return nil, fmt.Errorf("timed out after %dms waiting on lock at %s", opts.Timeout.Milliseconds(), opts.label())
			}
			time.Sleep(min(opts.retryEvery(), remaining))
		}
	}
	return tryAcquire(f, opts, opts.NonBlocking)
}

// AcquireAdvisoryFile serializes writers of the file at path without
// preventing unlocked readers from reading it. The lock is held on a sidecar,
// path + ".lock", that nothing renames or replaces, so it identifies the path
// rather than the file currently there: writers holding different handles,
// one opened before the file at path was renamed away and replaced and one
// opened after, still exclude each other. Unix also locks f itself, so a
// process that locks only the data file stays excluded; Windows does not,
// because byte-range locks there are mandatory and would block readers.
func AcquireAdvisoryFile(f *os.File, path string, opts Options) (*Lock, error) {
	if f == nil {
		return nil, fmt.Errorf("locking %s: nil file", opts.label())
	}
	return acquireAdvisoryFile(f, path, opts)
}

// AdvisoryLockPath returns the sidecar that [AcquireAdvisoryFile] locks for
// path.
func AdvisoryLockPath(path string) string {
	return path + ".lock"
}

// acquireSidecar takes the lock on the sidecar for path, creating it if
// needed, and closes it again on release.
func acquireSidecar(path string, opts Options) (*Lock, error) {
	lockPath := AdvisoryLockPath(path)
	f, err := os.OpenFile(lockPath, os.O_CREATE|os.O_RDWR, 0o600)
	if err != nil {
		return nil, fmt.Errorf("opening advisory lock file %q: %w", lockPath, err)
	}
	lock, err := Acquire(f, opts)
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return &Lock{
		f: f,
		release: func() error {
			return errors.Join(lock.Release(), f.Close())
		},
	}, nil
}

// OpenDirectoryLock opens the stable lock identity for a directory. Unix uses
// the directory itself; Windows maps its canonical path to a per-user lock file
// because LockFileEx rejects directory handles.
func OpenDirectoryLock(path string) (*os.File, string, error) {
	return openDirectoryLock(path)
}

// OpenDirectoryForSync opens a directory handle suitable for [os.File.Sync].
// Windows requires a native directory handle with write access; os.Open does
// not request it.
func OpenDirectoryForSync(path string) (*os.File, error) {
	return openDirectoryForSync(path)
}

// Release releases the lock. A second Release is a no-op.
func (l *Lock) Release() error {
	if l == nil || l.released {
		return nil
	}
	l.released = true
	return l.release()
}

// File is an open file this process holds a lock on, taken by [AcquireFile].
// Its Close is its release: it unlocks the file and then closes it, so the
// lock is free once Close returns.
//
// Closing the file alone would leave the lock held while any child this
// process forked has yet to exec. On unix the lock belongs to the open file
// description, which the child's copy of the descriptor shares until its exec
// closes that copy, so the next acquire, in this process or another, would
// find the free lock held.
//
// A File does not expose its *os.File, so code handed a File can close the
// file only through Close.
type File struct {
	file *os.File
	lock *Lock
}

// AcquireFile takes a lock on f, as [Acquire] does, and returns f as a File,
// whose Close releases the lock and closes f. When it returns an error, f is
// left open: the caller closes it, or tries again.
func AcquireFile(f *os.File, opts Options) (*File, error) {
	lock, err := Acquire(f, opts)
	if err != nil {
		return nil, err
	}
	return &File{file: f, lock: lock}, nil
}

// Fd returns the file's descriptor, as [os.File.Fd] does.
func (f *File) Fd() uintptr {
	return f.file.Fd()
}

// Close releases the lock and then closes the file. A second Close returns
// the file's error for closing it twice, and Close on a nil File returns
// [os.ErrInvalid], as [os.File.Close] does.
func (f *File) Close() error {
	if f == nil {
		return os.ErrInvalid
	}
	return errors.Join(f.lock.Release(), f.file.Close())
}

// With acquires a lock for fn and releases it before returning.
func With(f *os.File, opts Options, fn func() error) (returnErr error) {
	lock, err := Acquire(f, opts)
	if err != nil {
		return err
	}
	defer func() {
		if err := lock.Release(); err != nil {
			returnErr = errors.Join(returnErr, err)
		}
	}()
	return fn()
}
