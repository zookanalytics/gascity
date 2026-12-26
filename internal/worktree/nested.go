package worktree

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"

	"github.com/gastownhall/gascity/internal/git"
)

// GitDirReader names a checkout's private git directory, as
// internal/git.Git's GitDir does.
type GitDirReader interface {
	GitDir() (string, error)
}

// ManagedRefusal reports why the checkout whose private git directory g names
// must stay because `gc worktree ensure` provisioned it, or "" when no Ensure
// did. The provenance a completed Ensure publishes there names the one owner
// that provisioned the worktree, and only that owner removes it, through
// `gc worktree cleanup` with the attempt id that created it. Only a record
// that does not exist leaves the checkout to other removals; a git directory
// or a record that cannot be read keeps it.
func ManagedRefusal(g GitDirReader) string {
	reason, _ := managedRefusal(g)
	return reason
}

// managedRefusal is ManagedRefusal, and also reports whether its refusal is
// that the provenance cannot be read.
func managedRefusal(g GitDirReader) (reason string, unreadable bool) {
	gitDir, err := g.GitDir()
	if err != nil {
		return fmt.Sprintf("cannot read its worktree provenance: %v", err), true
	}
	provenance, err := ReadProvenanceAt(gitDir)
	if errors.Is(err, fs.ErrNotExist) {
		return "", false
	}
	if err != nil {
		return fmt.Sprintf("cannot read its worktree provenance: %v", err), true
	}
	return fmt.Sprintf("managed worktree of bead %s owned by %q; only its owner removes it (gc worktree cleanup)", provenance.BeadID, provenance.Owner), false
}

// NestedWorkError is the refusal CheckNestedWork returns for a tree that must
// stay because of what sits beneath it.
type NestedWorkError struct {
	// Reason says what beneath the tree keeps it, naming its path.
	Reason string
	// Unreadable reports that the walk could not read what keeps the tree, a
	// directory or a checkout beneath it, so whether work sits there is
	// unknown, rather than that it found work there.
	Unreadable bool
}

// Error returns the reason the tree stays.
func (e *NestedWorkError) Error() string { return e.Reason }

// CheckNestedWork returns a *NestedWorkError saying why the tree at dir must
// stay because a repository or a checkout beneath it holds work that removing
// the tree would lose, or nil when none does. Removing a tree deletes what its
// own status cannot see: `git worktree remove` deletes ignored paths even
// without --force, and a recursive delete reads nothing. So the walk reads
// every directory beneath the tree, whichever repository it belongs to.
// Remove and RemoveBroken run it just before they delete a tree. A caller
// runs it itself only to report what a removal would do without removing.
//
// A repository stored beneath the tree keeps it, because removing the tree
// deletes that repository with every commit, branch and stash in it. The walk
// knows a repository by its git directory, whatever its name (isGitDir): a
// clone's .git, a bare clone, or the git directory a checkout's .git file
// points at.
//
// A worktree (a `.git` file) keeps the tree while it has uncommitted changes,
// while its HEAD holds a commit no branch, tag or remote-tracking ref reaches,
// or while either cannot be read. Its commits live in its repository, which
// keeps the tree itself when it is stored beneath it, but a commit only a
// detached HEAD reaches goes once git prunes the removed worktree and collects
// what nothing reaches. A worktree `gc worktree ensure` provisioned keeps the
// tree too (ManagedRefusal), because only its owner removes it, and the
// provisioner refuses a path inside a registered worktree of its own
// repository only.
//
// A directory the walk cannot read keeps the tree. Ignored files that belong
// to no repository, such as build output and caches, go with it. The tree's
// own .git, a directory or a file, is not beneath it.
func CheckNestedWork(dir string) error {
	root := filepath.Clean(dir)
	var refusal string
	var unreadable bool
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		if d.IsDir() {
			if path == filepath.Join(root, ".git") {
				return fs.SkipDir // the tree's own repository
			}
			repo, err := isGitDir(path)
			if err != nil {
				return err
			}
			if repo {
				refusal = fmt.Sprintf("repository %s beneath it would be deleted with every commit in it", path)
				return fs.SkipAll
			}
			return nil
		}
		checkout := filepath.Dir(path)
		if d.Name() != ".git" || checkout == root {
			return nil
		}
		g := git.New(checkout)
		if reason, unread := managedRefusal(g); reason != "" {
			refusal, unreadable = fmt.Sprintf("worktree %s beneath it: %s", checkout, reason), unread
			return fs.SkipAll
		}
		status, err := g.StatusPorcelain()
		switch {
		case err != nil:
			refusal, unreadable = fmt.Sprintf("cannot read the state of checkout %s beneath it: %v", checkout, err), true
			return fs.SkipAll
		case status != "":
			refusal = fmt.Sprintf("checkout %s beneath it has uncommitted changes", checkout)
			return fs.SkipAll
		}
		unreachable, err := g.HasUnreachableCommitsResult()
		switch {
		case err != nil:
			refusal, unreadable = fmt.Sprintf("cannot read whether checkout %s beneath it holds commits no ref reaches: %v", checkout, err), true
			return fs.SkipAll
		case unreachable:
			refusal = fmt.Sprintf("checkout %s beneath it holds commits no branch, tag or remote-tracking ref reaches", checkout)
			return fs.SkipAll
		}
		return nil
	})
	if err != nil {
		return &NestedWorkError{Reason: fmt.Sprintf("cannot read every checkout beneath it: %v", err), Unreadable: true}
	}
	if refusal != "" {
		return &NestedWorkError{Reason: refusal, Unreadable: unreadable}
	}
	return nil
}

// isGitDir reports whether dir is a repository's git directory: one named
// .git, or one that carries HEAD beside an objects directory, as a bare
// repository does, whatever its name. A probe that fails for any reason but a
// missing entry returns its error.
func isGitDir(dir string) (bool, error) {
	if filepath.Base(dir) == ".git" {
		return true, nil
	}
	head, err := os.Lstat(filepath.Join(dir, "HEAD"))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if head.IsDir() {
		return false, nil
	}
	objects, err := os.Stat(filepath.Join(dir, "objects"))
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return objects.IsDir(), nil
}
