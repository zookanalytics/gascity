package main

import (
	"errors"
	"os"

	"github.com/gastownhall/gascity/internal/platform/filelock"
)

// lockedFile is a file this process opened and holds an exclusive lock on.
// Close is its only release: it unlocks the file and then closes it.
//
// Closing alone would leave the lock held while any child this process forked
// has yet to exec. A flock belongs to the open file description, which the
// child's copy of the descriptor shares until its exec closes that copy, so the
// next acquire, in this process or another, would read the free lock as held.
type lockedFile struct {
	file *os.File
	lock *filelock.Lock
}

// Close releases the lock and closes the file.
func (l *lockedFile) Close() error {
	return errors.Join(l.lock.Release(), l.file.Close())
}
