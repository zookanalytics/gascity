# Removing a worktree

gc deletes a worktree only through `Remove`, which has git remove a linked
worktree, and `RemoveBroken`, which deletes the folder of a broken worktree,
one whose git directory is gone (`internal/worktree/remove.go`). Each walks the
tree for nested work (`CheckNestedWork`) in the same call, just before it
deletes, and deletes nothing when the walk keeps the tree. `git worktree
remove` deletes ignored paths even without `--force`, so without the walk a
repository, or a checkout holding work, kept under an ignored path would go
with the tree.

Code outside this package never calls git's worktree removal and never deletes
a worktree's folder itself. `TestNoGitWorktreeRemoveOutsideWorktree` fails a
call of git's removal from anywhere else.

A removal's other checks belong to its caller, which makes them before the
call: whether a session still works in the tree, who owns the tree, and the
tree's own state. A caller that only reports what a removal would do, such as
a dry run or a check's report, runs `CheckNestedWork` itself.

The rollbacks inside `Ensure` and `RollbackAttempt` call git's removal
directly. Each removes a tree that its own provisioning attempt created and has
not yet handed to any session, so nothing can sit beneath it.

## gc's removals

| Removal | Triggered by |
|---|---|
| A closed session's worker_dir (`cmd/gc/session_worktree_prune.go`) | the controller, when a session's row closes (`reclaimClosedSessionWorkerDir`) |
| A closed bead's worktree (`cmd/gc/bead_worktree_reaper.go`) | the controller's tick (`tickReapClosedBeadWorktrees`) |
| A nested worktree in an agent's home (`internal/doctor/checks_semantic.go`) | `gc doctor --fix` (`NestedWorktreePruneCheck`) |
| A broken agent worktree (`internal/doctor/checks.go`) | `gc doctor --fix` (`WorktreeCheck`) |
| A worktree `gc worktree ensure` provisioned (`Cleanup`) | `gc worktree cleanup` |

Other removals run outside gc's Go code and do not walk. The T3 provider has
its server remove a thread's worktree (`removeWorktreeForThread` in
`internal/runtime/t3bridge/provider.go`). The core pack's `mol-polecat-commit`
and `mol-scoped-work` formulas have an agent run `git worktree remove --force`
(`internal/bootstrap/packs/core/formulas/`).

The worktree lifecycle, and the lessons of its cleanup bugs, are in
`engdocs/archive/backlogs/worktree-roadmap.md`.
