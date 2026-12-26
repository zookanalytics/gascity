package worktree

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/testutil"
)

// TestCheckNestedWork runs the walk over a real worktree holding one
// thing beneath it. A repository of any shape keeps the tree, and so does a
// worktree with uncommitted changes, with a commit only its detached HEAD
// reaches, whose state cannot be read, or that gc worktree ensure provisioned,
// and so does a directory the walk cannot read. Each refusal names the path
// that keeps the tree, and is Unreadable exactly when the walk could not read
// that path rather than found work there. A clean worktree, files that belong
// to no repository,
// a file named HEAD with no objects directory beside it and the tree's own
// .git keep nothing.
func TestCheckNestedWork(t *testing.T) {
	for _, tc := range []struct {
		name string
		// plant puts one thing beneath tree and returns the path a refusal
		// names, or "" when the tree may go.
		plant    func(t *testing.T, tree string) string
		wantText string
		// unreadable is whether the refusal says the walk could not read what
		// keeps the tree.
		unreadable bool
	}{
		{name: "nothing beneath it", plant: func(*testing.T, string) string { return "" }},
		{
			name: "files that belong to no repository",
			plant: func(t *testing.T, tree string) string {
				writeFile(t, filepath.Join(tree, "build", "out", "gc"), "binary")
				writeFile(t, filepath.Join(tree, "node_modules", "left-pad", "index.js"), "module.exports = 1")
				return ""
			},
		},
		{
			name: "a file named HEAD with no objects directory beside it",
			plant: func(t *testing.T, tree string) string {
				writeFile(t, filepath.Join(tree, "testdata", "responses", "HEAD"), "200 OK\n")
				return ""
			},
		},
		{
			name: "a clean worktree of another repository",
			plant: func(t *testing.T, tree string) string {
				other, _ := initTestRepo(t)
				runGit(t, other, "worktree", "add", "--quiet", "--detach", filepath.Join(tree, "worktrees", "clean"))
				return ""
			},
		},
		{
			name: "a bare clone holding a commit found nowhere else, deep in the tree",
			plant: func(t *testing.T, tree string) string {
				path := filepath.Join(tree, "cache", "mirrors", "other.git")
				testutil.PlantNestedWork(t, path, testutil.BareCloneWithUniqueCommit)
				return path
			},
			wantText: "would be deleted with every commit in it",
		},
		{
			name: "a clone with a commit its origin lacks",
			plant: func(t *testing.T, tree string) string {
				path := filepath.Join(tree, "vendor", "lib")
				testutil.PlantNestedWork(t, path, testutil.CloneWithUnpushedCommit)
				return filepath.Join(path, ".git")
			},
			wantText: "would be deleted with every commit in it",
		},
		{
			name: "a worktree of another repository with an uncommitted file",
			plant: func(t *testing.T, tree string) string {
				path := filepath.Join(tree, "worktrees", "dirty")
				testutil.PlantNestedWork(t, path, testutil.DirtyWorktreeOfAnotherRepository)
				return path
			},
			wantText: "has uncommitted changes",
		},
		{
			name: "a worktree of another repository whose index cannot be read",
			plant: func(t *testing.T, tree string) string {
				other, _ := initTestRepo(t)
				path := filepath.Join(tree, "worktrees", "corrupt")
				runGit(t, other, "worktree", "add", "--quiet", "--detach", path)
				index := filepath.Join(runGit(t, path, "rev-parse", "--absolute-git-dir"), "index")
				if err := os.WriteFile(index, []byte("not an index"), 0o644); err != nil {
					t.Fatalf("writing %s: %v", index, err)
				}
				return path
			},
			wantText:   "cannot read the state of checkout",
			unreadable: true,
		},
		{
			name: "a worktree whose detached HEAD holds a commit no ref reaches",
			plant: func(t *testing.T, tree string) string {
				other, _ := initTestRepo(t)
				path := filepath.Join(tree, "worktrees", "detached")
				runGit(t, other, "worktree", "add", "--quiet", "--detach", path)
				runGit(t, path, "commit", "--allow-empty", "-m", "only HEAD reaches this")
				return path
			},
			wantText: "holds commits no branch, tag or remote-tracking ref reaches",
		},
		{
			name: "a worktree whose HEAD names no commit yet",
			plant: func(t *testing.T, tree string) string {
				other, _ := initTestRepo(t)
				path := filepath.Join(tree, "worktrees", "unborn")
				runGit(t, other, "worktree", "add", "--quiet", "--detach", path)
				runGit(t, path, "symbolic-ref", "HEAD", "refs/heads/unborn")
				return path
			},
			wantText:   "cannot read whether checkout",
			unreadable: true,
		},
		{
			name: "a worktree whose git directory is gone",
			plant: func(t *testing.T, tree string) string {
				other, _ := initTestRepo(t)
				path := filepath.Join(tree, "worktrees", "broken")
				runGit(t, other, "worktree", "add", "--quiet", "--detach", path)
				gitDir := runGit(t, path, "rev-parse", "--absolute-git-dir")
				if err := os.RemoveAll(gitDir); err != nil {
					t.Fatalf("removing %s: %v", gitDir, err)
				}
				return path
			},
			wantText:   "cannot read its worktree provenance",
			unreadable: true,
		},
		{
			name: "a clean worktree gc worktree ensure provisioned",
			plant: func(t *testing.T, tree string) string {
				other, base := initTestRepo(t)
				root := filepath.Join(tree, "worktrees")
				path := filepath.Join(root, "gc-other")
				if _, err := Ensure(managedSpec(other, root, path, "work/gc-other", base)); err != nil {
					t.Fatalf("Ensure: %v", err)
				}
				return path
			},
			wantText: "managed worktree of bead gc-test",
		},
		{
			name: "a directory the walk cannot read",
			plant: func(t *testing.T, tree string) string {
				if os.Geteuid() == 0 {
					t.Skip("root reads a directory whatever its mode")
				}
				locked := filepath.Join(tree, "locked")
				if err := os.Mkdir(locked, 0o000); err != nil {
					t.Fatalf("mkdir %s: %v", locked, err)
				}
				t.Cleanup(func() { _ = os.Chmod(locked, 0o755) })
				return locked
			},
			wantText:   "cannot read every checkout beneath it",
			unreadable: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			repo, _ := initTestRepo(t)
			tree := filepath.Join(t.TempDir(), "tree")
			runGit(t, repo, "worktree", "add", "--quiet", "--detach", tree)
			keeps := tc.plant(t, tree)

			err := CheckNestedWork(tree)
			if keeps == "" {
				if err != nil {
					t.Fatalf("CheckNestedWork(%s) = %v, want nil", tree, err)
				}
				return
			}
			var kept *NestedWorkError
			if !errors.As(err, &kept) {
				t.Fatalf("CheckNestedWork(%s) = %v, want a *NestedWorkError", tree, err)
			}
			if !strings.Contains(kept.Reason, tc.wantText) || !strings.Contains(kept.Reason, keeps) {
				t.Fatalf("CheckNestedWork(%s) = %q, want it to say %q and name %s", tree, kept.Reason, tc.wantText, keeps)
			}
			if kept.Unreadable != tc.unreadable {
				t.Fatalf("CheckNestedWork(%s) = %q with Unreadable %t, want %t", tree, kept.Reason, kept.Unreadable, tc.unreadable)
			}
		})
	}
}

// TestCheckNestedWorkSkipsTheTreesOwnRepository runs the walk over a
// clone, whose own .git directory is a repository: it is the tree's, not one
// stored beneath it, so the walk keeps nothing for it.
func TestCheckNestedWorkSkipsTheTreesOwnRepository(t *testing.T) {
	repo, _ := initTestRepo(t)
	if err := CheckNestedWork(repo); err != nil {
		t.Fatalf("CheckNestedWork(%s) = %v, want nil for the tree's own .git", repo, err)
	}
}

func writeFile(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
}
