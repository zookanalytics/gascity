package worktree

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/git"
	"github.com/gastownhall/gascity/internal/testutil"
)

// recordingRemover is a Remover that records each worktree it is asked to
// remove, then removes it through git.
type recordingRemover struct {
	repo  *git.Git
	calls []string
}

func (r *recordingRemover) WorktreeRemove(path string, force bool) error {
	r.calls = append(r.calls, path)
	return r.repo.WorktreeRemove(path, force)
}

// nestedWorkCaseName names a subtest for no work ("") or for the work
// testutil plants.
func nestedWorkCaseName(work testutil.NestedWork) string {
	if work == "" {
		return "nothing beneath it"
	}
	return string(work)
}

// TestRemoveKeepsATreeHoldingNestedWork runs a forced Remove over a real clean
// worktree whose ignored nested/ folder holds work no other repository has.
// `git worktree remove --force` deletes that folder, and the worktree's own
// status reads clean, so only the walk sees the work: Remove returns a
// *NestedWorkError naming the path that keeps the tree, never asks the
// repository to remove the tree, and the work stays. With nothing beneath it,
// the worktree goes.
func TestRemoveKeepsATreeHoldingNestedWork(t *testing.T) {
	for _, work := range append([]testutil.NestedWork{""}, testutil.AllNestedWork...) {
		t.Run(nestedWorkCaseName(work), func(t *testing.T) {
			repo, _ := initTestRepo(t)
			excludeNested(t, repo)
			tree := filepath.Join(t.TempDir(), "tree")
			runGit(t, repo, "worktree", "add", "--quiet", "--detach", tree)
			nested := filepath.Join(tree, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
				if status := runGit(t, tree, "status", "--porcelain"); status != "" {
					t.Fatalf("precondition: the tree's own status = %q, want clean", status)
				}
			}
			remover := &recordingRemover{repo: git.New(repo)}

			err := Remove(remover, tree, true)
			if work == "" {
				if err != nil || len(remover.calls) != 1 {
					t.Fatalf("Remove = %v after removals %v; want the tree removed", err, remover.calls)
				}
				if _, statErr := os.Stat(tree); !os.IsNotExist(statErr) {
					t.Fatalf("Remove left %s: %v", tree, statErr)
				}
				return
			}
			var kept *NestedWorkError
			if !errors.As(err, &kept) || !strings.Contains(kept.Reason, nested) {
				t.Fatalf("Remove = %v, want a *NestedWorkError naming %s", err, nested)
			}
			if len(remover.calls) != 0 {
				t.Fatalf("Remove asked the repository to remove %v, want no removal", remover.calls)
			}
			if _, statErr := os.Stat(tree); statErr != nil {
				t.Fatalf("Remove removed the tree holding %s: %v", work, statErr)
			}
			intact(t)
		})
	}
}

// TestRemoveBrokenKeepsAFolderHoldingNestedWork runs RemoveBroken over a real
// worktree whose git directory is gone and whose nested/ folder holds work no
// other repository has: RemoveBroken returns a *NestedWorkError naming the
// path that keeps the folder, and the folder and the work stay. With nothing
// beneath it, the folder goes.
func TestRemoveBrokenKeepsAFolderHoldingNestedWork(t *testing.T) {
	for _, work := range append([]testutil.NestedWork{""}, testutil.AllNestedWork...) {
		t.Run(nestedWorkCaseName(work), func(t *testing.T) {
			repo, _ := initTestRepo(t)
			tree := filepath.Join(t.TempDir(), "tree")
			runGit(t, repo, "worktree", "add", "--quiet", "--detach", tree)
			gitDir := runGit(t, tree, "rev-parse", "--absolute-git-dir")
			if err := os.RemoveAll(gitDir); err != nil {
				t.Fatalf("removing %s: %v", gitDir, err)
			}
			nested := filepath.Join(tree, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
			}

			err := RemoveBroken(tree)
			if work == "" {
				if err != nil {
					t.Fatalf("RemoveBroken = %v, want the folder removed", err)
				}
				if _, statErr := os.Stat(tree); !os.IsNotExist(statErr) {
					t.Fatalf("RemoveBroken left %s: %v", tree, statErr)
				}
				return
			}
			var kept *NestedWorkError
			if !errors.As(err, &kept) || !strings.Contains(kept.Reason, nested) {
				t.Fatalf("RemoveBroken = %v, want a *NestedWorkError naming %s", err, nested)
			}
			if _, statErr := os.Stat(tree); statErr != nil {
				t.Fatalf("RemoveBroken removed the folder holding %s: %v", work, statErr)
			}
			intact(t)
		})
	}
}
