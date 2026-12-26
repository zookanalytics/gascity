package worktree

import "os"

// Remover removes a linked worktree from the repository that registers it, as
// internal/git.Git's WorktreeRemove does.
type Remover interface {
	WorktreeRemove(path string, force bool) error
}

// Remove removes the linked worktree at path through repo, a checkout of the
// repository that registers it, forced when force is set, unless work beneath
// the tree would go with it. It walks the tree (CheckNestedWork) just before
// the removal and returns the walk's *NestedWorkError, removing nothing, when
// the walk keeps the tree. Every other check of a removal, such as liveness,
// ownership or the tree's own status, is its caller's, made before the call.
func Remove(repo Remover, path string, force bool) error {
	if err := CheckNestedWork(path); err != nil {
		return err
	}
	return repo.WorktreeRemove(path, force)
}

// RemoveBroken deletes the folder at path whole, unless work beneath it would
// go with it. It is for a worktree whose git directory is gone, which git can
// no longer remove, and its caller establishes that the worktree is broken. It
// walks the folder (CheckNestedWork) just before the delete and returns the
// walk's *NestedWorkError, deleting nothing, when the walk keeps the folder.
func RemoveBroken(path string) error {
	if err := CheckNestedWork(path); err != nil {
		return err
	}
	return os.RemoveAll(path)
}
