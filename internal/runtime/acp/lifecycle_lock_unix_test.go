//go:build unix

package acp

import (
	"syscall"
	"testing"
)

// TestLifecycleLockCloseReleasesWhileADescriptorCopyIsOpen covers a child this
// process forks while it holds a session's lifecycle lock, such as the agent
// process Start spawns: until the child's exec closes its copy of the lock's
// descriptor, the copy shares the open file description the lock belongs to.
// syscall.Dup makes that copy without a fork. Releasing the lock must free it
// with the copy still open, or the next Start or Stop of the session finds its
// lifecycle operation in progress.
func TestLifecycleLockCloseReleasesWhileADescriptorCopyIsOpen(t *testing.T) {
	p := newTestProvider(t)
	name := testName()
	held, err := p.lockLifecycle(name, true)
	if err != nil {
		t.Fatalf("taking the lifecycle lock: %v", err)
	}
	child, err := syscall.Dup(int(held.Fd()))
	if err != nil {
		t.Fatalf("copying the lock's descriptor: %v", err)
	}
	defer syscall.Close(child) //nolint:errcheck // test cleanup
	if err := held.Close(); err != nil {
		t.Fatalf("releasing the lifecycle lock: %v", err)
	}
	again, err := p.lockLifecycle(name, true)
	if err != nil {
		t.Fatalf("taking the lifecycle lock after its release, with a copy of its descriptor still open: %v", err)
	}
	if err := again.Close(); err != nil {
		t.Fatalf("releasing the second lifecycle lock: %v", err)
	}
}
