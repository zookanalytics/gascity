package main

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

func openManagedDoltLifecycleLock(cityPath string) (*os.File, managedDoltRuntimeLayout, error) {
	layout, err := resolveManagedDoltRuntimeLayout(cityPath)
	if err != nil {
		return nil, managedDoltRuntimeLayout{}, err
	}
	if err := os.MkdirAll(filepath.Dir(layout.LockFile), 0o755); err != nil {
		return nil, managedDoltRuntimeLayout{}, fmt.Errorf("create managed dolt lock dir: %w", err)
	}
	f, err := os.OpenFile(layout.LockFile, os.O_CREATE|os.O_RDWR, 0o644)
	if err != nil {
		return nil, managedDoltRuntimeLayout{}, fmt.Errorf("open managed dolt lock: %w", err)
	}
	return f, layout, nil
}

// tryManagedDoltLifecycleLock takes the managed Dolt lifecycle lock on f
// without waiting and returns f as the held lock, or nil when another holder
// has it. A nil lock or an error leaves f open: the caller closes it, or tries
// again.
func tryManagedDoltLifecycleLock(f *os.File) (*filelock.File, error) {
	if f == nil {
		return nil, fmt.Errorf("nil managed dolt lock file")
	}
	held, err := filelock.AcquireFile(f, filelock.Options{
		Mode:        filelock.Exclusive,
		NonBlocking: true,
		Label:       f.Name(),
	})
	if err == nil {
		return held, nil
	}
	if errors.Is(err, filelock.ErrBusy) {
		return nil, nil
	}
	return nil, fmt.Errorf("lock managed dolt lifecycle: %w", err)
}

// releaseManagedDoltLifecycleLock releases the lock and closes its file.
func releaseManagedDoltLifecycleLock(held *filelock.File) {
	if held == nil {
		return
	}
	_ = held.Close()
}
