//go:build unix

package events

import (
	"bytes"
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// TestForceRotateReleasesTheArchivedLogsLockWhileADescriptorCopyIsOpen covers
// a child this process forks while a rotation holds the active log's data-file
// lock: until the child's exec closes its copy of the descriptor, the copy
// shares the open file description the lock belongs to. syscall.Dup makes that
// copy without a fork. The rotation must release the lock on the log it
// archives, or a writer that locks only the data file, as an older binary
// does, finds that log still locked once the rotation is done with it.
func TestForceRotateReleasesTheArchivedLogsLockWhileADescriptorCopyIsOpen(t *testing.T) {
	path := filepath.Join(t.TempDir(), "events.jsonl")
	rec, err := NewFileRecorder(path, &bytes.Buffer{})
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Close() //nolint:errcheck // test cleanup
	rec.Record(Event{Type: BeadCreated, Actor: "human", Subject: "gc-1"})

	// A description of its own on the log the rotation archives, which stays
	// on that file after the rename.
	probe, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer probe.Close() //nolint:errcheck // test cleanup
	rec.mu.Lock()
	child, err := syscall.Dup(int(rec.file.Fd()))
	rec.mu.Unlock()
	if err != nil {
		t.Fatalf("copying the active log's descriptor: %v", err)
	}
	defer syscall.Close(child) //nolint:errcheck // test cleanup

	res, err := rec.ForceRotate()
	if err != nil {
		t.Fatalf("ForceRotate: %v", err)
	}
	if !res.Rotated {
		t.Fatalf("ForceRotate did not rotate: %+v", res)
	}
	<-res.Done
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		t.Fatalf("locking the archived log after the rotation, with a copy of the recorder's descriptor still open: %v", err)
	}
	if err := syscall.Flock(int(probe.Fd()), syscall.LOCK_UN); err != nil {
		t.Fatalf("unlocking the archived log: %v", err)
	}
}
