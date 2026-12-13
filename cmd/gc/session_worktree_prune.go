package main

import (
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/contract"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/git"
	"github.com/gastownhall/gascity/internal/pathutil"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/workdir"
	"github.com/gastownhall/gascity/internal/worktree"
)

// gitProbe is the slice of internal/git.Git used by the worker-dir
// auto-prune path. Defined as an interface so tests can inject a fake
// without standing up real git worktrees.
type gitProbe interface {
	IsRepo() bool
	GitDir() (string, error)
	CurrentBranch() (string, error)
	HasUncommittedWork() bool
	HasUnpushedCommitsResult() (bool, error)
	HasUnreachableCommitsResult() (bool, error)
	StatusPorcelain() (string, error)
	WorktreeList() ([]git.Worktree, error)
	WorktreeMove(src, dst string) error
	WorktreeRemove(path string, force bool) error
}

// newGitProbe returns a gitProbe scoped to the given directory. Indirected
// through a package-level var so tests can stub the git invocations.
var newGitProbe = func(workDir string) gitProbe { return git.New(workDir) }

// managedWorktreeRefusal reports why the prune must leave the worktree gp
// probes, or "" when the worktree is the closing session's own. A worktree
// whose private git directory holds the provenance a completed
// `gc worktree ensure` published is a managed worktree: the provenance names
// the one owner that provisioned it, and only that owner removes it, through
// `gc worktree cleanup` with the attempt id that created it. A closing
// session is never that owner, even when the controller started it inside the
// worktree because its work bead names one (verifiedPoolTriggerWorkDir). Only
// a record that does not exist makes the worktree the session's; a git dir or
// record that cannot be read keeps the worktree.
func managedWorktreeRefusal(gp gitProbe) string {
	gitDir, err := gp.GitDir()
	if err != nil {
		return fmt.Sprintf("cannot read its worktree provenance: %v", err)
	}
	provenance, err := worktree.ReadProvenanceAt(gitDir)
	if errors.Is(err, fs.ErrNotExist) {
		return ""
	}
	if err != nil {
		return fmt.Sprintf("cannot read its worktree provenance: %v", err)
	}
	return fmt.Sprintf("managed worktree of bead %s owned by %q; only its owner removes it (gc worktree cleanup)", provenance.BeadID, provenance.Owner)
}

// Reason codes recorded in a .worktree-stale marker's reason= header field
// by writeWorktreeStaleMarker; these are the worker_dir-reclaim gates.
const (
	worktreeStaleReasonUncommittedWork = "uncommitted-work"
	worktreeStaleReasonUnpushedCommits = "unpushed-commits"
)

// worktreeLivenessInputs bundles the liveness signals the worker_dir auto-prune
// consults before removing a closed session's worktree: the authoritative
// process-table scan (live) and the working directories open sessions record,
// each with the session that records it (sessionDirs). The reconciler gathers
// both once per pass and shares the same value across every prune decision in
// that pass, matching the closed-bead reaper's own once-per-pass gather — the
// process-table walk is far more expensive than the per-worktree git probes.
type worktreeLivenessInputs struct {
	live        liveWorktreeState
	sessionDirs []sessionWorkDir
	// reread lists the open sessions' directories again just before the
	// removal (worktreeRereadBlocksPrune), so a session that starts in the
	// folder while the probes run, under names the caller does not hold,
	// keeps it. Nil checks nothing more.
	reread func() ([]sessionWorkDir, error)
}

// sessionWorkDir is one working directory an open session row records, with
// that row's id: the prune of a closed row drops the entries of that row alone,
// so another open row recording the same directory still blocks.
type sessionWorkDir struct {
	sessionID string
	dir       string
}

// openSessionWorkDirs lists the working directories each of infos records
// (sessionRecordedWorktreeDirs), each with its session's id, a relative one
// resolved against cityPath as a session's start resolves it
// (resolveWorkDirAgainstCity): the active-session side of the worker_dir
// prune's liveness inputs. A directory that does not resolve to an absolute
// path is left out.
func openSessionWorkDirs(cityPath string, infos []sessionpkg.Info) []sessionWorkDir {
	var out []sessionWorkDir
	for _, info := range infos {
		var seen []string
		for _, dir := range sessionRecordedWorktreeDirs(info) {
			dir = resolveWorkDirAgainstCity(cityPath, strings.TrimSpace(dir))
			if dir == "" || !filepath.IsAbs(dir) || slices.Contains(seen, dir) {
				continue
			}
			seen = append(seen, dir)
			out = append(out, sessionWorkDir{sessionID: info.ID, dir: dir})
		}
	}
	return out
}

// worktreeLivenessBlocksPrune reports whether the liveness snapshot forbids
// removing workerDir, the worktree of the closed session selfID, logging the
// reason to stderr when it does. It is the shared gate both prune forms consult
// before the git-state probes, so a clean tree — the normal resting state of a
// healthy agent between commits — can no longer read as prunable while a
// process is running in it.
//
// The directories selfID records are dropped from the active-session
// cross-check before it runs: a pass gathers sessionDirs from the snapshot
// taken at tick start, which still lists the session being pruned as open, so
// its own recorded directory would otherwise read as a live signal against its
// own worktree and no clean pool worktree would ever be reclaimed. Only
// selfID's entries are dropped: another open session recording the same
// directory, such as the next session in the same pool slot, still blocks. The
// /proc cwd scan is consulted unchanged — a process genuinely still running in
// the tree (a drain in flight, a crash adoption, a reaped-but-live runtime) is a
// real liveness signal and still blocks.
//
// It fails closed: an indeterminate scan (scanned=false) blocks removal,
// because a scan that observed nothing running is indistinguishable from one
// that could not run at all. A live process cwd, or a different open session
// recorded as working at or beneath workerDir, also blocks. This is the same
// shared boundary (bead_worktree_liveness.go) the closed-bead reaper and the
// doctor prune check read; liveness is a fact about which directory a running
// process occupies and names no role.
//
// No .worktree-stale marker is written for a liveness block: unlike the
// git-state gates, liveness is transient and self-resolving once the process
// exits, and writing into a tree a process is actively using would race that
// process.
func worktreeLivenessBlocksPrune(workerDir string, liveness worktreeLivenessInputs, selfID string, stderr io.Writer) bool {
	if !liveness.live.scanned {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: liveness scan unavailable (failing closed)\n", workerDir) //nolint:errcheck
		return true
	}
	var sessionDirs []string
	for _, d := range liveness.sessionDirs {
		if d.sessionID != selfID {
			sessionDirs = append(sessionDirs, d.dir)
		}
	}
	if isLive, why := worktreeIsLive(workerDir, liveness.live, sessionDirs); isLive {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, why) //nolint:errcheck
		return true
	}
	return false
}

// worktreeRereadBlocksPrune reports whether the open sessions, listed again
// through liveness.reread once the folder is moved aside (removeWorktreeAside),
// forbid removing workerDir, the worktree of the closed session selfID,
// logging the reason to stderr when they do. A session that started in the
// folder before the move records the folder from its row's creation, before
// its runtime starts, so it keeps the folder. A list that does not read keeps
// the folder too.
func worktreeRereadBlocksPrune(workerDir string, liveness worktreeLivenessInputs, selfID string, stderr io.Writer) bool {
	if liveness.reread == nil {
		return false
	}
	dirs, err := liveness.reread()
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: listing open sessions again: %v\n", workerDir, err) //nolint:errcheck
		return true
	}
	return worktreeLivenessBlocksPrune(workerDir, worktreeLivenessInputs{live: liveWorktreeState{scanned: true}, sessionDirs: dirs}, selfID, stderr)
}

// closedSessionPrunesWorkerDir reports whether the closing session's
// worker_dir is removed: its agent's prune_worker_dir, else whether the
// session is an unnamed pool seat, pool-managed and no configured named
// session (isNamedSessionInfo), since a pool seat's folder goes and any other
// session's stays. A configured named session that still carries a pool
// marker keeps its folder: the sync that clears the marker need not have run
// before a command or the API closes the row. The agent is resolved as the
// session was built
// (sessionWakeResolveAgentInfo), which finds a rig's stamped copy of a
// scope = "rig" agent; a template the config no longer has sets nothing.
// Whether the removal is safe is the caller's to check.
func closedSessionPrunesWorkerDir(info sessionpkg.Info, cfg *config.City) bool {
	if agent := sessionWakeResolveAgentInfo(info, cfg); agent != nil && agent.PruneWorkerDir != nil {
		return *agent.PruneWorkerDir
	}
	return isPoolManagedSessionInfo(info) && !isNamedSessionInfo(info)
}

// nestedCheckoutRefusal reports why workerDir must stay because a repository
// or a checkout beneath it holds work that removing the folder would lose, or
// "" when none does. `git worktree remove --force` deletes everything under
// the folder, ignored paths included, and the folder's own status cannot see
// what an ignored path holds, so the walk reads every directory beneath the
// folder, whichever repository it belongs to.
//
// A repository stored beneath the folder keeps it, because removing the folder
// deletes that repository with every commit, branch and stash in it. The walk
// knows a repository by its git directory, whatever its name (isGitDir): a
// clone's .git, a bare clone, or the git directory a checkout's .git file
// points at.
//
// A worktree (a `.git` file) keeps the folder while it has uncommitted
// changes, while its HEAD holds a commit no branch, tag or remote-tracking ref
// reaches, or while either cannot be read. Its commits live in its
// repository, which keeps the folder itself when it is stored beneath it, but
// a commit only a detached HEAD reaches goes once git prunes the removed
// worktree and collects what nothing reaches. A
// worktree `gc worktree ensure` provisioned keeps the folder too, as
// managedWorktreeRefusal keeps the folder itself, because only its owner
// removes it, and the provisioner refuses a path inside a registered worktree
// of its own repository only. A session started by hand can cut a change's
// worktree, of any repository, inside its own folder.
//
// A directory the walk cannot read keeps the folder. Ignored files that belong
// to no repository, such as build output and caches, go with it.
func nestedCheckoutRefusal(workerDir string) string {
	root := filepath.Clean(workerDir)
	var refusal string
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if path == root {
			return nil
		}
		if d.IsDir() {
			if path == filepath.Join(root, ".git") {
				return fs.SkipDir // the folder's own repository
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
		gp := newGitProbe(checkout)
		if reason := managedWorktreeRefusal(gp); reason != "" {
			refusal = fmt.Sprintf("worktree %s beneath it: %s", checkout, reason)
			return fs.SkipAll
		}
		if gp.HasUncommittedWork() {
			refusal = fmt.Sprintf("checkout %s beneath it has uncommitted changes, or its state cannot be read", checkout)
			return fs.SkipAll
		}
		unreachable, err := gp.HasUnreachableCommitsResult()
		switch {
		case err != nil:
			refusal = fmt.Sprintf("cannot read whether checkout %s beneath it holds commits no ref reaches: %v", checkout, err)
			return fs.SkipAll
		case unreachable:
			refusal = fmt.Sprintf("checkout %s beneath it holds commits no branch, tag or remote-tracking ref reaches", checkout)
			return fs.SkipAll
		}
		return nil
	})
	if err != nil {
		return fmt.Sprintf("cannot read every checkout beneath it: %v", err)
	}
	return refusal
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

// writeWorktreeStaleMarker records why workerDir was left in place instead of
// pruned, so cleanupClosedBeadAgentHomeWorktrees (agent_home_worktree_cleanup.go)
// can later detect when it's safe to reclaim. Best-effort: write failures are
// logged but never alter the caller's control flow.
//
// The marker is a machine-readable header (branch=, worktree=, reason=,
// blocking=, at=, written-by=) census/recovery tooling can grep, followed by
// a blank line and self-contained prose for whoever finds the marker next.
func writeWorktreeStaleMarker(gp gitProbe, workerDir, reason string, stderr io.Writer) {
	branch, err := gp.CurrentBranch()
	if err != nil {
		branch = ""
	}
	var dirty string
	if reason == worktreeStaleReasonUncommittedWork {
		status, statusErr := gp.StatusPorcelain()
		if statusErr != nil {
			// The marker is still worth writing without the listing.
			fmt.Fprintf(stderr, "session reconciler: reading git status for %s marker in %s: %v\n", worktreeStaleFileName, workerDir, statusErr) //nolint:errcheck
		} else {
			dirty = status
		}
	}
	// blocking=no: the reconciler declined to prune an already-closed
	// worktree. It does not stop the live agent still working in it.
	header := fmt.Sprintf("branch=%s\nworktree=%s\nreason=%s\nblocking=no\nat=%s\nwritten-by=session-reconciler\n\n",
		branch, workerDir, reason, time.Now().UTC().Format(time.RFC3339))
	content := header + worktreeStaleGuidance(reason, dirty)
	if err := writeFileReplacing(filepath.Join(workerDir, worktreeStaleFileName), []byte(content)); err != nil {
		fmt.Fprintf(stderr, "session reconciler: writing %s marker for %s: %v\n", worktreeStaleFileName, workerDir, err) //nolint:errcheck
	}
}

// writeFileReplacing writes data to path through a temp file in the same
// directory and renames it into place, so a reader never sees a torn file
// and a symlink planted at path is replaced rather than followed.
func writeFileReplacing(path string, data []byte) (err error) {
	tmp, err := os.CreateTemp(filepath.Dir(path), filepath.Base(path)+".tmp-*")
	if err != nil {
		return err
	}
	defer func() {
		if err != nil {
			_ = os.Remove(tmp.Name())
		}
	}()
	if _, err = tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err = tmp.Close(); err != nil {
		return err
	}
	if err = os.Chmod(tmp.Name(), 0o644); err != nil {
		return err
	}
	return os.Rename(tmp.Name(), path)
}

// worktreeStaleGuidance returns the self-contained WHAT HAPPENED / WHAT TO
// DO / NEVER prose for a .worktree-stale marker. An agent recovering
// from a marker reads this text and nothing else, so every reason code —
// including one this function doesn't recognize — must produce guidance
// rather than leave the reader with nothing. Commands are written bare
// (no "git -C"), since the reader is standing in the worktree the marker
// lives in. The prune that writes these markers is attempted once, when the
// session bead closes, and nothing re-enters it afterwards, so the guidance
// must not promise an automatic retry: it states what was found, how to
// resolve it, that the marker is advisory (blocking=no), and that nothing
// re-checks it, so the reader removes it once resolved.
func worktreeStaleGuidance(reason, dirtyPaths string) string {
	switch reason {
	case worktreeStaleReasonUncommittedWork:
		return fmt.Sprintf(`WHAT HAPPENED
  This worktree still has uncommitted changes, so the session reconciler
  left it in place instead of removing it. Nothing was discarded. This
  marker is advisory (blocking=no): it does not stop you working here.
%s
WHAT TO DO
  1. Look before you touch anything. These changes may belong to an
     earlier session, not to you:
       git status --porcelain
       git diff
  2. Keep what is worth keeping by naming its paths (git prints paths
     with special characters in quotes):
       git add <path>... && git commit -m "..."
  3. Discard only changes you are sure are yours and do not need, one
     named path at a time:
       git restore <path>
     "??" entries are untracked: git restore leaves them alone. Commit one
     by naming it (git add <path>), or delete it by name (rm <path>) once
     you are sure it is yours.
  4. When nothing other than this marker is left dirty (the marker
     itself shows as ?? .worktree-stale), remove it. The session
     reconciler does not re-check it, so it stays until you do:
       rm .worktree-stale

NEVER
  Do not delete this worktree by hand with rm -rf. That destroys
  uncommitted work before you've had a chance to look at it.
  Do not run git restore ., git reset --hard or git clean here. They
  discard everything at once, and the changes may belong to an
  earlier session.
`, formatDirtyBlock(dirtyPaths))

	case worktreeStaleReasonUnpushedCommits:
		return `WHAT HAPPENED
  This worktree has commits that haven't been pushed to origin, so the
  session reconciler left it in place instead of removing it. Nothing
  was discarded. This marker is advisory (blocking=no): it does not stop
  you working here.

WHAT TO DO
  1. See what hasn't been pushed:
       git log HEAD --oneline --not --remotes
  2. Push the branch so the commits are safe on the remote. Do not add
     -u: a role or session branch must never gain an upstream.
       git push origin HEAD
     If this rig has no origin, or this branch must not be pushed,
     cherry-pick the commits onto the feature branch that owns the work,
     or sling the work to the agent that does.
  3. Once the commits are safe, remove this marker. The session
     reconciler does not re-check it, so it stays until you do:
       rm .worktree-stale

NEVER
  Do not delete this worktree by hand with rm -rf. That destroys commits
  that exist nowhere else.
`

	default:
		return fmt.Sprintf(`WHAT HAPPENED
  The session reconciler left this worktree marked as needing attention,
  with reason=%s. Nothing was discarded -- these markers never remove
  work on their own. This marker is advisory (blocking=no): it does not
  stop you working here.

WHAT TO DO
  1. Inspect the state before changing anything:
       git status
       git log --oneline -5
  2. Once you understand what's blocking cleanup, resolve it.
  3. Then remove this marker. The session reconciler does not re-check
     it, so it stays until you do:
       rm .worktree-stale

NEVER
  Do not delete this worktree by hand with rm -rf, and do not run
  git reset --hard to force past this without understanding why it's
  here.
`, reason)
	}
}

// maxDirtyPathsListed bounds the dirty-path listing in a marker: agents read
// the whole marker at session start.
const maxDirtyPathsListed = 50

// formatDirtyBlock renders git status --porcelain output as the marker's
// "Dirty paths" section, or "" when there is nothing to list. Each entry
// keeps its two-column status code (TrimRight, not TrimSpace, so " M" and
// "M " stay distinguishable), the list is capped at maxDirtyPathsListed, and
// a legend explains the codes.
func formatDirtyBlock(dirtyPaths string) string {
	trimmed := strings.TrimRight(dirtyPaths, "\n")
	if trimmed == "" {
		return ""
	}
	lines := strings.Split(trimmed, "\n")
	var b strings.Builder
	b.WriteString("\nDirty paths:\n")
	for i, line := range lines {
		if i == maxDirtyPathsListed {
			fmt.Fprintf(&b, "  ... and %d more; run git status --porcelain\n", len(lines)-maxDirtyPathsListed)
			break
		}
		b.WriteString("  ")
		b.WriteString(strings.TrimRight(line, " \t\r"))
		b.WriteString("\n")
	}
	b.WriteString("  Codes: ?? untracked, first letter staged, second letter unstaged (M modified,\n" +
		"  A added, D deleted). The first entry may be missing its leading space.\n")
	return b.String()
}

// pruneAgentHomeWorktreeIfSafe removes the worktree at the closed session's
// worker_dir, after applying doctor's NestedWorktreePruneCheck safety gates
// minus its repo-global stash probe (refs/stash is shared across worktrees
// and survives `git worktree remove`; ga-pyp2oh), plus the liveness gate, so
// a closed session whose process is still running (a drain in flight, a crash
// adoption, a reaped-but-live runtime) does not have its worker_dir
// force-removed out from under it. Returns true when the removal actually
// happened.
//
// The decision is mechanical, never role-coupled: when the session's agent
// asks for it (closedSessionPrunesWorkerDir), a worktree that lives under the
// configured worktrees root (workdir.WorktreesRoot), is a git worktree no
// provisioner owns, has nothing live working in it, and probes clean is safe
// to reclaim, whichever rig the session's template names, or none. The removal
// runs through the repository the gates probed (worktreeRemovalRoot).
//
// liveness is the pass's once-gathered liveness snapshot (the process-table
// cwd scan plus the open sessions' recorded working directories); the caller
// gathers it once and shares it across every prune decision in the pass.
//
// No-op when:
//   - cfg.Daemon.AutoPruneWorkerDir is false
//   - the session bead has no worker_dir metadata
//   - the session's agent keeps the folder (closedSessionPrunesWorkerDir)
//   - the worker_dir does not live under the configured worktrees root
//     (workdir.WorktreesRoot)
//   - the worker_dir is missing on disk or has no .git pointer
//   - the worker_dir is a managed worktree, or its provenance cannot be read
//     (managedWorktreeRefusal)
//   - a live process, or a different open session, is working at or beneath the
//     worker_dir, or the liveness scan is indeterminate (fails closed)
//   - the worktree has uncommitted changes or unpushed commits
//   - a repository or a git checkout beneath it holds work the removal would
//     lose, or the folder cannot be read whole (nestedCheckoutRefusal)
//   - the worktree's repository cannot list its worktrees
//   - the folder cannot move aside: its aside path is taken, or git refuses
//     the move, as it does for a worktree with populated submodules
//     (removeWorktreeAside)
//   - another open session records the folder when the open sessions are
//     listed again once it is moved aside, or that list does not read
//     (worktreeRereadBlocksPrune); the folder then moves back
//
// Removal failures are logged but never surfaced — an orphaned worktree
// still shows up via `gc doctor` later, which is the operator's existing
// reclaim path.
func pruneAgentHomeWorktreeIfSafe(session beads.Bead, cityPath string, cfg *config.City, liveness worktreeLivenessInputs, stderr io.Writer) bool {
	if cfg == nil || !cfg.Daemon.AutoPruneWorkerDirEnabled() {
		return false
	}
	workerDir := strings.TrimSpace(contract.WorkerDirFromMetadata(session.Metadata))
	if workerDir == "" {
		return false
	}
	if !closedSessionPrunesWorkerDir(sessionInfoFromBead(session), cfg) {
		return false
	}
	if !filepath.IsAbs(workerDir) {
		return false
	}

	wtRoot := workdir.WorktreesRoot(cityPath)
	if !pathutil.PathWithin(wtRoot, workerDir) || pathutil.SamePath(wtRoot, workerDir) {
		return false
	}

	if _, err := os.Stat(filepath.Join(workerDir, ".git")); err != nil {
		// Already gone, or never a worktree — nothing to do.
		return false
	}

	gp := newGitProbe(workerDir)
	if !gp.IsRepo() {
		return false
	}
	if reason := managedWorktreeRefusal(gp); reason != "" {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, reason) //nolint:errcheck
		return false
	}
	// Liveness before the git-state probes: a clean tree is the normal resting
	// state of a healthy agent between commits, so those probes alone cannot
	// see a live worktree, and checking first also avoids writing a stale
	// marker into a tree a process is still using.
	if worktreeLivenessBlocksPrune(workerDir, liveness, session.ID, stderr) {
		return false
	}
	if gp.HasUncommittedWork() {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: has uncommitted changes\n", workerDir) //nolint:errcheck
		writeWorktreeStaleMarker(gp, workerDir, worktreeStaleReasonUncommittedWork, stderr)
		return false
	}
	hasUnpushed, err := gp.HasUnpushedCommitsResult()
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: unpushed probe failed: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	if hasUnpushed {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: has unpushed commits\n", workerDir) //nolint:errcheck
		writeWorktreeStaleMarker(gp, workerDir, worktreeStaleReasonUnpushedCommits, stderr)
		return false
	}
	if reason := nestedCheckoutRefusal(workerDir); reason != "" {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, reason) //nolint:errcheck
		return false
	}

	root, err := worktreeRemovalRoot(gp, workerDir)
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	if !removeWorktreeAside(root, workerDir, session.ID, liveness, stderr) {
		return false
	}
	fmt.Fprintf(stderr, "session reconciler: pruned worker_dir %s (session %s)\n", workerDir, session.Metadata["session_name"]) //nolint:errcheck
	return true
}

// pruneAgentHomeWorktreeIfSafeInfo is the session.Info form of
// pruneAgentHomeWorktreeIfSafe: the worker_dir read routes through
// session.WorkerDirFromInfo (the canonical→legacy Info fallback equivalent to
// contract.WorkerDirFromMetadata) and the log line reads
// Info.SessionNameMetadata — every safety gate (including the shared liveness
// gate) and the removal itself are unchanged. Byte-identical to the raw form,
// which survives for its test callers.
func pruneAgentHomeWorktreeIfSafeInfo(info sessionpkg.Info, cityPath string, cfg *config.City, liveness worktreeLivenessInputs, stderr io.Writer) {
	if cfg == nil || !cfg.Daemon.AutoPruneWorkerDirEnabled() {
		return
	}
	workerDir := strings.TrimSpace(sessionpkg.WorkerDirFromInfo(info))
	if workerDir == "" {
		return
	}
	if !closedSessionPrunesWorkerDir(info, cfg) {
		return
	}
	if !filepath.IsAbs(workerDir) {
		return
	}

	wtRoot := workdir.WorktreesRoot(cityPath)
	if !pathutil.PathWithin(wtRoot, workerDir) || pathutil.SamePath(wtRoot, workerDir) {
		return
	}

	if _, err := os.Stat(filepath.Join(workerDir, ".git")); err != nil {
		return
	}

	gp := newGitProbe(workerDir)
	if !gp.IsRepo() {
		return
	}
	if reason := managedWorktreeRefusal(gp); reason != "" {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, reason) //nolint:errcheck
		return
	}
	// Liveness before the git-state probes: a clean tree is the normal resting
	// state of a healthy agent between commits, so those probes alone cannot
	// see a live worktree, and checking first also avoids writing a stale
	// marker into a tree a process is still using.
	if worktreeLivenessBlocksPrune(workerDir, liveness, info.ID, stderr) {
		return
	}
	if gp.HasUncommittedWork() {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: has uncommitted changes\n", workerDir) //nolint:errcheck
		writeWorktreeStaleMarker(gp, workerDir, worktreeStaleReasonUncommittedWork, stderr)
		return
	}
	hasUnpushed, err := gp.HasUnpushedCommitsResult()
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: unpushed probe failed: %v\n", workerDir, err) //nolint:errcheck
		return
	}
	if hasUnpushed {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: has unpushed commits\n", workerDir) //nolint:errcheck
		writeWorktreeStaleMarker(gp, workerDir, worktreeStaleReasonUnpushedCommits, stderr)
		return
	}
	if reason := nestedCheckoutRefusal(workerDir); reason != "" {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, reason) //nolint:errcheck
		return
	}

	root, err := worktreeRemovalRoot(gp, workerDir)
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return
	}
	if !removeWorktreeAside(root, workerDir, info.ID, liveness, stderr) {
		return
	}
	fmt.Fprintf(stderr, "session reconciler: pruned worker_dir %s (session %s)\n", workerDir, info.SessionNameMetadata) //nolint:errcheck
}

// worktreeRemovalRoot returns the directory the prune runs
// `git worktree remove` from for workerDir, the worktree gp probes: its
// repository's main worktree, which the worktree's own list names first. The
// removal so goes through the repository every gate probed, whichever rig the
// session's template names, or none, and never runs from the directory it
// deletes, which git refuses in some configurations. A list that cannot be
// read, or a worker_dir that is its repository's main worktree, which
// `git worktree remove` does not remove, keeps the folder.
func worktreeRemovalRoot(gp gitProbe, workerDir string) (string, error) {
	entries, err := gp.WorktreeList()
	if err != nil {
		return "", fmt.Errorf("cannot list its repository's worktrees: %w", err)
	}
	if len(entries) == 0 || strings.TrimSpace(entries[0].Path) == "" {
		return "", errors.New("its repository lists no main worktree")
	}
	if pathutil.SamePath(entries[0].Path, workerDir) {
		return "", errors.New("it is its repository's main worktree, not a linked worktree")
	}
	return entries[0].Path, nil
}

// removeWorktreeAside removes workerDir, a linked worktree of the repository
// whose main worktree is root, for the closed session selfID, and reports
// whether it did. It first moves the folder aside (worktreeAsidePath) with
// `git worktree move`, one rename, so a session that starts in workerDir from
// then on finds no folder there and starts in a fresh one. It then lists the
// open sessions again (worktreeRereadBlocksPrune). A session that started in
// the folder before the move records the folder on its row, which it writes
// before its runtime starts, so that list sees it, and the folder moves back.
// What it removes is the moved folder, which no session can start in.
//
// The folder stays where it is when its aside path is taken, such as by a
// folder an earlier removal moved there and did not remove, or when git
// refuses the move. A folder that is to move back stays aside, logged, when
// something is at workerDir again, since git would move it inside that.
func removeWorktreeAside(root, workerDir, selfID string, liveness worktreeLivenessInputs, stderr io.Writer) bool {
	gp := newGitProbe(root)
	aside := worktreeAsidePath(workerDir)
	if reason := pathTaken(aside); reason != "" {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: cannot move it aside: %s\n", workerDir, reason) //nolint:errcheck
		return false
	}
	if err := gp.WorktreeMove(workerDir, aside); err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	if worktreeRereadBlocksPrune(workerDir, liveness, selfID, stderr) {
		if reason := pathTaken(workerDir); reason != "" {
			fmt.Fprintf(stderr, "session reconciler: worker_dir %s stays at %s: %s\n", workerDir, aside, reason) //nolint:errcheck
		} else if err := gp.WorktreeMove(aside, workerDir); err != nil {
			fmt.Fprintf(stderr, "session reconciler: worker_dir %s stays at %s: %v\n", workerDir, aside, err) //nolint:errcheck
		}
		return false
	}
	if err := gp.WorktreeRemove(aside, true); err != nil {
		fmt.Fprintf(stderr, "session reconciler: pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	return true
}

// worktreeAsidePath is where removeWorktreeAside moves workerDir before
// removing it: a hidden sibling, so the move is a rename within one directory.
func worktreeAsidePath(workerDir string) string {
	dir, base := filepath.Split(filepath.Clean(workerDir))
	return filepath.Join(dir, "."+base+".removing")
}

// pathTaken reports why a worktree cannot move to path: an entry is there,
// which git would move the worktree inside, or path cannot be read. It returns
// "" when nothing is at path.
func pathTaken(path string) string {
	_, err := os.Lstat(path)
	switch {
	case err == nil:
		return path + " exists"
	case errors.Is(err, fs.ErrNotExist):
		return ""
	default:
		return err.Error()
	}
}

// pruneWorktree is pruneAgentHomeWorktreeIfSafeInfo; a test observes it.
var pruneWorktree = pruneAgentHomeWorktreeIfSafeInfo

// closedWorkerDirDispatch runs the worker_dir reclaim of a session the bead
// event watcher saw close on a goroutine of its own, so a slow git probe does
// not hold event delivery. Tests swap it for a synchronous call.
var closedWorkerDirDispatch = func(fn func()) { go fn() }

// reclaimClosedSessionWorkerDir is the controller's one step that removes a
// closed session's worker_dir. recordSessionListEvent hands it each session
// close the bead event watcher derives (session.ListTransitions), and the
// watcher reads every writer's bead events: the reconcilers', a command run as
// its own process, the API's, a rollback's, a bd hook's. So every close reaches
// it, whichever writer closed the row, and a row that closes while no
// controller runs keeps its folder, since no watcher sees the close.
//
// It returns at once for a city whose auto-prune is off, a session that
// records no worker_dir, and one whose agent keeps it
// (closedSessionPrunesWorkerDir); any other close goes to
// closedWorkerDirDispatch, counted as store work until it ends, so a city that
// goes quiescent waits for its reads. One reclaim runs at a time.
func (cs *controllerState) reclaimClosedSessionWorkerDir(closed sessionpkg.Info) {
	cfg := cs.Config()
	if cfg == nil || !cfg.Daemon.AutoPruneWorkerDirEnabled() {
		return
	}
	workerDir := strings.TrimSpace(sessionpkg.WorkerDirFromInfo(closed))
	if workerDir == "" || !closedSessionPrunesWorkerDir(closed, cfg) {
		return
	}
	sessions := cs.Stores().Sessions()
	if sessions == (beads.SessionStore{}) {
		return
	}
	cityPath := cs.CityPath()
	closedWorkerDirDispatch(cs.trackStoreWork(func() {
		cs.workerDirReclaim.Lock()
		defer cs.workerDirReclaim.Unlock()
		reclaimClosedWorkerDir(sessionpkg.NewStore(sessions), closed.ID, cityPath, cfg, os.Stderr)
	}))
}

// reclaimClosedWorkerDir removes the worker_dir of the closed session row id
// when its agent asks for it and every safety gate passes
// (pruneAgentHomeWorktreeIfSafeInfo). It reads the row, which keeps its folder
// when it reopened since or does not read, and leaves a worker_dir that is not
// an absolute path to a checkout, since it holds nothing to remove. It then
// gathers the liveness inputs: the process-table walk, and the working
// directories every open session row records (session.Store.ListAll, a row
// that lost its session label included), listed again once the folder is
// moved aside (removeWorktreeAside), which a session of any name that starts
// in the folder meets. Both lists read the store, not the controller's cache,
// which holds a row another process wrote only once that write's event
// arrives. An open-row list that does not read, or reads only in part, keeps
// the folder.
//
// From the first list through the removal it holds the city's locks on the
// closed row's session name, alias and identity
// (session.WithCitySessionIdentifierLocks), the locks a session's creator
// takes on the names it creates under. A pool slot's next session is created
// under the slot's identity, which the closed row records as its agent name
// (poolSessionCreateLockIdentifiers), so its row is in the store before the
// first list, which keeps the folder, or is created once the folder is gone,
// and the session starts in a fresh one. A lock that cannot be taken keeps
// the folder.
func reclaimClosedWorkerDir(sessions *sessionpkg.Store, id, cityPath string, cfg *config.City, stderr io.Writer) {
	info, err := sessions.Get(id)
	if err != nil {
		fmt.Fprintf(stderr, "worker_dir prune: reading closed session %s: %v\n", id, err) //nolint:errcheck
		return
	}
	if !info.Closed {
		return
	}
	workerDir := strings.TrimSpace(sessionpkg.WorkerDirFromInfo(info))
	if !filepath.IsAbs(workerDir) {
		return
	}
	if _, err := os.Stat(filepath.Join(workerDir, ".git")); err != nil {
		return
	}
	openDirs := func() ([]sessionWorkDir, error) {
		open, err := sessions.ListAll(sessionpkg.ListAllOptions{Live: true})
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(open, func(o sessionpkg.Info) bool { return o.ID == id }) {
			return nil, fmt.Errorf("session %s is open again", id)
		}
		return openSessionWorkDirs(cityPath, open), nil
	}
	names := []string{info.SessionName, info.Alias, info.AgentName}
	err = sessionpkg.WithCitySessionIdentifierLocks(cityPath, names, func() error {
		dirs, err := openDirs()
		if err != nil {
			return fmt.Errorf("listing open sessions: %w", err)
		}
		pruneWorktree(info, cityPath, cfg, worktreeLivenessInputs{live: collectLiveWorktreeStateFn(), sessionDirs: dirs, reread: openDirs}, stderr)
		return nil
	})
	if err != nil {
		fmt.Fprintf(stderr, "worker_dir prune: not pruning closed session %s: %v\n", id, err) //nolint:errcheck
	}
}
