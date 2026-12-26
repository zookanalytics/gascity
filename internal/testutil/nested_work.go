package testutil

import (
	"os"
	"path/filepath"
	"testing"
)

// NestedWork is work that a repository or a checkout holds and no other
// repository has, so a test can plant it beneath a tree and check that a
// removal of the tree keeps it.
type NestedWork string

// The work PlantNestedWork makes.
const (
	// BareCloneWithUniqueCommit is a bare clone holding a commit no other
	// repository has.
	BareCloneWithUniqueCommit NestedWork = "a bare clone holding a commit found nowhere else"
	// CloneWithUnpushedCommit is a clone holding a commit its origin lacks.
	CloneWithUnpushedCommit NestedWork = "a clone holding a commit its origin lacks"
	// DirtyWorktreeOfAnotherRepository is a linked worktree of another
	// repository with an uncommitted file.
	DirtyWorktreeOfAnotherRepository NestedWork = "a linked worktree of another repository with an uncommitted file"
)

// AllNestedWork lists the work PlantNestedWork makes.
var AllNestedWork = []NestedWork{BareCloneWithUniqueCommit, CloneWithUnpushedCommit, DirtyWorktreeOfAnotherRepository}

// PlantNestedWork makes path hold work, from a repository of its own under
// t.TempDir, and returns a check that fails the test unless that work is still
// at path. path's parent is created when missing. Every git command runs in a
// repository of its own, so a broken checkout around path does not stop it.
func PlantNestedWork(t testing.TB, path string, work NestedWork) func(testing.TB) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("creating the parent of %s: %v", path, err)
	}
	origin, _ := InitGitRepo(t)
	switch work {
	case BareCloneWithUniqueCommit:
		RunGit(t, origin, "clone", "--quiet", "--bare", origin, path)
		RunGit(t, path, "config", "user.email", "test@test.com")
		RunGit(t, path, "config", "user.name", "Test")
		commit := RunGit(t, path, "commit-tree", "HEAD^{tree}", "-p", "HEAD", "-m", "found nowhere else")
		RunGit(t, path, "update-ref", "refs/heads/unique", commit)
		return commitKept(path, work, commit)
	case CloneWithUnpushedCommit:
		RunGit(t, origin, "clone", "--quiet", origin, path)
		RunGit(t, path, "config", "user.email", "test@test.com")
		RunGit(t, path, "config", "user.name", "Test")
		RunGit(t, path, "commit", "--allow-empty", "-m", "not pushed")
		return commitKept(path, work, RunGit(t, path, "rev-parse", "HEAD"))
	case DirtyWorktreeOfAnotherRepository:
		RunGit(t, origin, "worktree", "add", "--quiet", "--detach", path)
		draft := filepath.Join(path, "draft.txt")
		if err := os.WriteFile(draft, []byte("unsaved\n"), 0o644); err != nil {
			t.Fatalf("writing %s: %v", draft, err)
		}
		return func(t testing.TB) {
			t.Helper()
			if data, err := os.ReadFile(draft); err != nil || string(data) != "unsaved\n" {
				t.Fatalf("%s at %s lost its uncommitted file: %q, %v", work, path, data, err)
			}
		}
	default:
		t.Fatalf("PlantNestedWork: unknown work %q", work)
		return nil
	}
}

// commitKept returns a check that fails the test unless the repository at path
// still holds commit.
func commitKept(path string, work NestedWork, commit string) func(testing.TB) {
	return func(t testing.TB) {
		t.Helper()
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s at %s is gone: %v", work, path, err)
		}
		RunGit(t, path, "cat-file", "-e", commit+"^{commit}")
	}
}
