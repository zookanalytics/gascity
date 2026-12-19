package config

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

const repoCacheLockName = ".packman-cache.lock"

// ErrRepoCacheBusy reports that another process holds a conflicting repo-cache
// lock. Only a non-blocking acquisition returns it; the rest wait instead.
var ErrRepoCacheBusy = errors.New("repo cache is busy")

// repoCacheLockOptions selects which repo-cache lock an acquisition takes and
// how it behaves under contention.
type repoCacheLockOptions struct {
	mode        filelock.Mode
	createRoot  bool
	nonBlocking bool
}

// withRepoCacheLock runs fn while holding the repo-cache lock opts selects on
// root's lock file. A root that does not exist runs fn unlocked, unless
// opts.createRoot creates it first.
func withRepoCacheLock(root string, opts repoCacheLockOptions, fn func() error) error {
	if opts.createRoot {
		if err := os.MkdirAll(root, 0o755); err != nil {
			return fmt.Errorf("creating repo cache root: %w", err)
		}
	} else if _, err := os.Stat(root); err != nil {
		if os.IsNotExist(err) {
			return fn()
		}
		return fmt.Errorf("checking repo cache root: %w", err)
	}
	lockPath := filepath.Join(root, repoCacheLockName)
	lockFile, err := os.OpenFile(lockPath, os.O_RDWR|os.O_CREATE, 0o644)
	if err != nil {
		return fmt.Errorf("opening repo cache lock file: %w", err)
	}
	held, err := filelock.AcquireFile(lockFile, filelock.Options{
		Mode:        opts.mode,
		NonBlocking: opts.nonBlocking,
		Label:       lockPath,
	})
	if err != nil {
		_ = lockFile.Close()
		// Contention on a nonblocking acquire is a busy cache. Everything
		// else is a real failure and must not be mistaken for one.
		if errors.Is(err, filelock.ErrBusy) {
			return ErrRepoCacheBusy
		}
		return fmt.Errorf("locking repo cache: %w", err)
	}
	defer held.Close() //nolint:errcheck
	return fn()
}

// WithRepoCacheReadLock runs fn while holding the shared repo-cache lock if
// the cache root exists. It does not create cache files or directories.
func WithRepoCacheReadLock(root string, fn func() error) error {
	return withRepoCacheLock(root, repoCacheLockOptions{mode: filelock.Shared}, fn)
}

// TryWithRepoCacheReadLock runs fn while holding the shared repo-cache lock,
// returning ErrRepoCacheBusy immediately instead of waiting when another
// process holds the lock exclusively.
//
// Use this only where a missed result is acceptable and a stall is not, such
// as command discovery or shell completion: a single cache write holds the
// exclusive lock for as long as its network clone takes, and every blocking
// reader on the machine queues behind it. Callers whose answer must be
// correct — installers, prune, bootstrap, skills materialization — keep using
// WithRepoCacheReadLock and wait.
func TryWithRepoCacheReadLock(root string, fn func() error) error {
	return withRepoCacheLock(root, repoCacheLockOptions{mode: filelock.Shared, nonBlocking: true}, fn)
}

// WithRepoCacheWriteLock runs fn while holding the exclusive repo-cache lock,
// waiting for whoever holds it. Callers whose answer must be correct —
// installers, prune, bootstrap — want this.
func WithRepoCacheWriteLock(root string, fn func() (string, error)) (string, error) {
	return withRepoCacheWriteLock(root, false, fn)
}

// withRepoCacheWriteLock runs fn under the exclusive repo-cache lock. With
// nonBlocking it returns ErrRepoCacheBusy immediately rather than waiting for
// a writer that may be doing a network clone: cache repair reached from an
// advisory load is better skipped than waited on, and the next authoritative
// command repairs it.
func withRepoCacheWriteLock(root string, nonBlocking bool, fn func() (string, error)) (string, error) {
	var result string
	err := withRepoCacheLock(root, repoCacheLockOptions{
		mode:        filelock.Exclusive,
		createRoot:  true,
		nonBlocking: nonBlocking,
	}, func() error {
		var fnErr error
		result, fnErr = fn()
		return fnErr
	})
	return result, err
}

func withRepoCacheReadLockForPath(path string, nonBlocking bool, fn func() error) error {
	root, ok := repoCacheRootForPath(path)
	if !ok {
		return fn()
	}
	if nonBlocking {
		return TryWithRepoCacheReadLock(root, fn)
	}
	return WithRepoCacheReadLock(root, fn)
}

func repoCacheRootForPath(path string) (string, bool) {
	abs, err := filepath.Abs(path)
	if err != nil {
		abs = path
	}
	for _, root := range repoCacheRootCandidates() {
		if pathWithinDir(abs, root) {
			return root, true
		}
	}
	return "", false
}

func repoCacheRootCandidates() []string {
	var roots []string
	add := func(root string) {
		if root == "" {
			return
		}
		abs, err := filepath.Abs(root)
		if err != nil {
			abs = root
		}
		for _, existing := range roots {
			if existing == abs {
				return
			}
		}
		roots = append(roots, abs)
	}
	if gcHome := ImplicitGCHome(); gcHome != "" {
		add(filepath.Join(gcHome, "cache", "repos"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		add(filepath.Join(home, ".gc", "cache", "repos"))
	}
	return roots
}

func pathWithinDir(path, dir string) bool {
	rel, err := filepath.Rel(dir, path)
	if err != nil {
		return false
	}
	return rel == "." || (!filepath.IsAbs(rel) && rel != ".." && !strings.HasPrefix(rel, ".."+string(os.PathSeparator)))
}
