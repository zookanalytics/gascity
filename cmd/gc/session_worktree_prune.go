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
	"syscall"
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
	StatusPorcelain() (string, error)
	WorktreeList() ([]git.Worktree, error)
	WorktreeRemove(path string, force bool) error
}

// newGitProbe returns a gitProbe scoped to the given directory. Indirected
// through a package-level var so tests can stub the git invocations.
var newGitProbe = func(workDir string) gitProbe { return git.New(workDir) }

// managedWorktreeRefusal reports why the prune must leave the worktree gp
// probes because `gc worktree ensure` provisioned it (worktree.ManagedRefusal),
// or "" when the worktree is the closing session's own. A closing session is
// never a managed worktree's owner, even when the controller started it inside
// the worktree because its work bead names one (verifiedPoolTriggerWorkDir).
func managedWorktreeRefusal(gp gitProbe) string {
	return worktree.ManagedRefusal(gp)
}

// Reason codes recorded in a .worktree-stale marker's reason= header field
// by writeWorktreeStaleMarker; these are the worker_dir-reclaim gates.
const (
	worktreeStaleReasonUncommittedWork = "uncommitted-work"
	worktreeStaleReasonUnpushedCommits = "unpushed-commits"
)

// worktreeLivenessInputs bundles what the worker_dir auto-prune consults before
// removing a closed session's worktree: the authoritative process-table scan
// (live), and the working directories other session rows record that keep the
// folder, each with the row that records it (sessionDirs, from
// sessionRecordWorkDirs). reclaimClosedWorkerDir gathers them for each closed
// session whose folder it may remove.
type worktreeLivenessInputs struct {
	live        liveWorktreeState
	sessionDirs []sessionWorkDir
	// reread lists the session rows' directories again just before the
	// removal (worktreeRereadBlocksPrune), so a session that starts in the
	// folder while the probes run, under names the caller does not hold,
	// keeps it. Nil checks nothing more.
	reread func() ([]sessionWorkDir, error)
}

// sessionWorkDir is one working directory a session row records, with that
// row's id, agent name and whether it is closed: the prune of a closed row
// drops the entries of that row alone, so another row recording the same
// directory still blocks, and the keep names the row that blocks it.
type sessionWorkDir struct {
	sessionID string
	agentName string
	closed    bool
	dir       string
}

// sessionRecordWorkDirs lists the working directories rows record that keep
// the folder of closing, the closed session whose worker_dir the prune
// removes, each with the row that records it. Every directory an open row
// records counts (sessionRecordedWorktreeDirs). A closed row's own directories
// count (sessionOwnWorkDirs), since a task work_dir belongs to its bead, except
// on the rows of closing's agent whose agent removes their folder
// (closedSessionPrunesWorkerDir), such as a pool slot's earlier sessions, so a
// slot's history never keeps its folder. A named session carries an agent name
// of its own, so its rows count even when it runs closing's template. A row
// with no agent name counts as another agent's. A relative directory resolves
// against cityPath as a session's start resolves it
// (resolveWorkDirAgainstCity), and one that does not resolve to an absolute
// path is left out. closing's own entries stay in the list for the gate to
// drop by id (sessionRecordsBlockPrune).
func sessionRecordWorkDirs(cityPath string, cfg *config.City, closing sessionpkg.Info, rows []sessionpkg.Info) []sessionWorkDir {
	agent := strings.TrimSpace(closing.AgentName)
	var out []sessionWorkDir
	for _, row := range rows {
		dirs := sessionRecordedWorktreeDirs(row)
		if row.Closed {
			if agent != "" && strings.TrimSpace(row.AgentName) == agent && closedSessionPrunesWorkerDir(row, cfg) {
				continue
			}
			dirs = sessionOwnWorkDirs(row)
		}
		var seen []string
		for _, dir := range dirs {
			dir = resolveWorkDirAgainstCity(cityPath, strings.TrimSpace(dir))
			if dir == "" || !filepath.IsAbs(dir) || slices.Contains(seen, dir) {
				continue
			}
			seen = append(seen, dir)
			out = append(out, sessionWorkDir{sessionID: row.ID, agentName: strings.TrimSpace(row.AgentName), closed: row.Closed, dir: dir})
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
// A process running at or beneath workerDir blocks (worktreeIsLive): a drain
// in flight, a crash adoption or a reaped-but-live runtime is a real liveness
// signal. So does another session row that records workerDir or a folder
// inside it (sessionRecordsBlockPrune), such as the next session in the same
// pool slot, or another agent whose folder it is. The directories selfID
// records are dropped first, so the closed session's own folder never keeps
// itself.
//
// It fails closed: an indeterminate scan (scanned=false) blocks removal,
// because a scan that observed nothing running is indistinguishable from one
// that could not run at all. The process check is the same shared boundary
// (bead_worktree_liveness.go) the closed-bead reaper and the doctor prune check
// read; liveness is a fact about which directory a running process occupies and
// names no role.
//
// No .worktree-stale marker is written for any of these blocks: the marker's
// guidance is about the session's own uncommitted or unpushed work. A liveness
// block resolves itself once the process exits, writing into a tree a process
// is actively using would race that process, and a folder another session
// records is that session's to keep.
func worktreeLivenessBlocksPrune(workerDir string, liveness worktreeLivenessInputs, selfID string, stderr io.Writer) bool {
	if !liveness.live.scanned {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: liveness scan unavailable (failing closed)\n", workerDir) //nolint:errcheck
		return true
	}
	if isLive, why := worktreeIsLive(workerDir, liveness.live, nil); isLive {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, why) //nolint:errcheck
		return true
	}
	return sessionRecordsBlockPruneBounded(workerDir, liveness.sessionDirs, selfID, stderr)
}

// recordedFolderCompareTimeout bounds how long a prune waits for its
// comparison of the folders other session rows record
// (sessionRecordsBlockPruneBounded). A comparison that has not answered cannot
// say the folders are apart, so the folder stays, as it does for any folder
// the disk cannot answer for. The deadline sits far above what a comparison
// takes while the disk answers, so it ends only a wait on a lookup the disk is
// not answering. A value too short keeps a folder the prune would have
// removed, and one too long holds the closing slot's next session and every
// later reclaim that much longer. A test shortens it.
var recordedFolderCompareTimeout = 10 * time.Second

// sessionRecordsBlockPruneBounded is sessionRecordsBlockPrune under
// recordedFolderCompareTimeout. The comparison looks up on disk folders that
// rows recorded long ago, such as a previous host's home, and a lookup through
// an automount or a network filesystem can wait without limit, while the prune
// holds the closing slot's name locks and the controller's one reclaim
// (reclaimClosedWorkerDir). So a comparison that has not answered by the
// deadline keeps the folder, logging that it did not finish, and the prune
// returns, which lets those go. A lookup cannot be interrupted, so the
// comparison runs on a goroutine of its own, which ends once the disk answers,
// and its late answer goes unread.
func sessionRecordsBlockPruneBounded(workerDir string, dirs []sessionWorkDir, selfID string, stderr io.Writer) bool {
	type comparison struct {
		keep bool
		log  string
	}
	answered := make(chan comparison, 1)
	go func() {
		var log strings.Builder
		keep := sessionRecordsBlockPrune(workerDir, dirs, selfID, &log)
		answered <- comparison{keep: keep, log: log.String()}
	}()
	timeout := recordedFolderCompareTimeout
	deadline := time.NewTimer(timeout)
	defer deadline.Stop()
	select {
	case c := <-answered:
		io.WriteString(stderr, c.log) //nolint:errcheck
		return c.keep
	case <-deadline.C:
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: comparing the folders other sessions record did not finish within %s (failing closed)\n", workerDir, timeout) //nolint:errcheck
		return true
	}
}

// sessionRecordsBlockPrune reports whether a row other than selfID's records
// workerDir, or a folder inside it, among dirs (sessionRecordWorkDirs),
// logging to stderr which row and which folder when one does. The disk
// decides whether two names are one folder (recordedFolderProbe), so a link,
// another letter case or another Unicode form of the name keeps the folder
// wherever the disk takes the names for one folder. An open row's directory
// also keeps the folder by its name once links are resolved
// (pathutil.NormalizePathForCompare), which covers a folder a session's row
// records before its start creates it. A folder the disk cannot answer for,
// other than one that does not exist, keeps the folder too. Its lookups can
// wait without limit, so the prune runs it under a deadline
// (sessionRecordsBlockPruneBounded).
func sessionRecordsBlockPrune(workerDir string, dirs []sessionWorkDir, selfID string, stderr io.Writer) bool {
	var probe *recordedFolderProbe
	wt := pathutil.NormalizePathForCompare(workerDir)
	for _, d := range dirs {
		if d.sessionID == selfID {
			continue
		}
		rel := folderApart
		if !d.closed {
			if rd := pathutil.NormalizePathForCompare(d.dir); rd == wt {
				rel = folderIs
			} else if pathAtOrUnder(wt, rd) {
				rel = folderInside
			}
		}
		if rel == folderApart {
			if probe == nil {
				p, err := newRecordedFolderProbe(workerDir)
				if err != nil {
					fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: reading it to compare the folders other sessions record: %v (failing closed)\n", workerDir, err) //nolint:errcheck
					return true
				}
				probe = p
			}
			var err error
			if rel, err = probe.relation(d.dir); err != nil {
				fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: comparing %s, which %s records: %v (failing closed)\n", workerDir, d.dir, d.describe(), err) //nolint:errcheck
				return true
			}
		}
		switch rel {
		case folderIs:
			fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s records it as %s\n", workerDir, d.describe(), d.dir) //nolint:errcheck
			return true
		case folderInside:
			fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s records %s, which lies inside it\n", workerDir, d.describe(), d.dir) //nolint:errcheck
			return true
		}
	}
	return false
}

// describe names the row d comes from for a keep's log line: whether it is
// open or closed, its id, and its agent when it records one.
func (d sessionWorkDir) describe() string {
	state := "open"
	if d.closed {
		state = "closed"
	}
	if d.agentName == "" {
		return fmt.Sprintf("%s session %s", state, d.sessionID)
	}
	return fmt.Sprintf("%s session %s of agent %s", state, d.sessionID, d.agentName)
}

// folderRelation is how a folder a session row records stands to the folder a
// prune removes.
type folderRelation int

const (
	// folderApart is a folder that is neither the removed folder nor inside
	// it, or one that does not exist.
	folderApart folderRelation = iota
	// folderIs is the removed folder itself, under any name.
	folderIs
	// folderInside lies inside the removed folder.
	folderInside
)

// recordedFolderProbe answers, for one prune, how folders session rows record
// stand to the folder the prune removes, asking the disk (os.SameFile) instead
// of comparing names, so it needs no case or Unicode tables. A city can keep
// every session row it has made, so the probe remembers each answer by name,
// and each missing folder it finds with everything beneath it: the rows that
// record one folder, or folders under one missing folder, such as a previous
// host's home, cost one lookup between them.
type recordedFolderProbe struct {
	target  os.FileInfo
	missing []string
	answers map[string]folderAnswer
	// stat reads each folder lookup compares with target. It is
	// recordedFolderStat, which a test replaces in one probe to make one read
	// fail.
	stat func(string) (os.FileInfo, error)
}

// recordedFolderStat is the read each recorded-folder probe takes for its
// stat when it is made: os.Stat, which a test replaces to make a read of the
// probe a prune makes wait.
var recordedFolderStat = os.Stat

// folderAnswer is one remembered answer of recordedFolderProbe.relation.
type folderAnswer struct {
	rel folderRelation
	err error
}

// newRecordedFolderProbe returns a probe for the folder workerDir names.
func newRecordedFolderProbe(workerDir string) (*recordedFolderProbe, error) {
	target, err := os.Stat(workerDir)
	if err != nil {
		return nil, err
	}
	return &recordedFolderProbe{target: target, answers: make(map[string]folderAnswer), stat: recordedFolderStat}, nil
}

// relation reports how dir, an absolute folder a session row records, stands
// to the probe's folder: folderIs when the disk takes them for one folder,
// folderInside when the probe's folder is an ancestor of dir once dir's links
// are resolved, and folderApart otherwise, a dir that does not exist included.
// An error means the disk cannot answer for dir, such as a folder behind one
// the process may not enter, a link loop, or a folder on dir's resolved path
// that fails to read while the probe compares it. A folder on that path that
// is gone by the time it is read is no error.
func (p *recordedFolderProbe) relation(dir string) (folderRelation, error) {
	dir = filepath.Clean(dir)
	if a, ok := p.answers[dir]; ok {
		return a.rel, a.err
	}
	rel, err := p.lookup(dir)
	p.answers[dir] = folderAnswer{rel: rel, err: err}
	return rel, err
}

// lookup is relation without the remembered answers.
func (p *recordedFolderProbe) lookup(dir string) (folderRelation, error) {
	for _, m := range p.missing {
		if pathAtOrUnder(m, dir) {
			return folderApart, nil
		}
	}
	resolved, err := filepath.EvalSymlinks(dir)
	if err != nil {
		if !pathDoesNotExist(err) {
			return folderApart, err
		}
		if m := shallowestMissingAncestor(dir); m != "" {
			p.missing = append(p.missing, m)
		}
		return folderApart, nil
	}
	rel, cur := folderIs, resolved
	for {
		fi, err := p.stat(cur)
		if err != nil && !pathDoesNotExist(err) {
			return folderApart, err
		}
		if err == nil && os.SameFile(fi, p.target) {
			return rel, nil
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			return folderApart, nil
		}
		rel, cur = folderInside, parent
	}
}

// shallowestMissingAncestor returns the shortest of dir and its ancestors that
// does not exist, or "" when each exists or one cannot be read. A link in the
// middle of dir is followed, as the kernel follows it.
func shallowestMissingAncestor(dir string) string {
	chain := []string{dir}
	for cur := dir; filepath.Dir(cur) != cur; {
		cur = filepath.Dir(cur)
		chain = append(chain, cur)
	}
	for i := len(chain) - 1; i >= 0; i-- {
		if _, err := os.Lstat(chain[i]); err != nil {
			if pathDoesNotExist(err) {
				return chain[i]
			}
			return ""
		}
	}
	return ""
}

// pathDoesNotExist reports whether err says a path names nothing: a missing
// entry, or a path that runs through a file as if it were a folder.
func pathDoesNotExist(err error) bool {
	return errors.Is(err, fs.ErrNotExist) || errors.Is(err, syscall.ENOTDIR)
}

// worktreeRereadBlocksPrune reports whether the session rows, listed again
// through liveness.reread just before the removal
// (removeClosedSessionWorktree), forbid removing workerDir, the worktree of the
// closed session selfID, logging the reason to stderr when they do. A session
// that started in the folder since the first list records the folder from its
// row's creation, before its runtime starts, so it keeps the folder. A list
// that does not read keeps the folder too.
func worktreeRereadBlocksPrune(workerDir string, liveness worktreeLivenessInputs, selfID string, stderr io.Writer) bool {
	if liveness.reread == nil {
		return false
	}
	dirs, err := liveness.reread()
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: listing the sessions again: %v\n", workerDir, err) //nolint:errcheck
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
// liveness holds the process-table cwd scan and the working directories other
// session rows record (worktreeLivenessInputs).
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
//   - a live process is working at or beneath the worker_dir, or the liveness
//     scan is indeterminate (fails closed)
//   - another session row, open or closed, records the worker_dir or a folder
//     inside it, under any name the disk takes for it, or that comparison
//     does not finish in time (sessionRecordsBlockPruneBounded)
//   - the worktree has uncommitted changes or unpushed commits
//   - the worktree's repository cannot list its worktrees
//   - another session row records the folder when the session rows are
//     listed again just before the removal, or that list does not read
//     (worktreeRereadBlocksPrune)
//   - a repository or a git checkout beneath it holds work the removal would
//     lose, or the folder cannot be read whole, which the removal itself
//     checks just before it deletes the folder (worktree.Remove)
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

	root, err := worktreeRemovalRoot(gp, workerDir)
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	if !removeClosedSessionWorktree(root, workerDir, session.ID, liveness, stderr) {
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

	root, err := worktreeRemovalRoot(gp, workerDir)
	if err != nil {
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return
	}
	if !removeClosedSessionWorktree(root, workerDir, info.ID, liveness, stderr) {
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

// removeClosedSessionWorktree removes workerDir, a linked worktree of the
// repository whose main worktree is root, for the closed session selfID, and
// reports whether it did. Its last check of its own lists the session rows
// again (worktreeRereadBlocksPrune): a session that started in the folder
// since the first list records the folder on its row, which it writes before
// its runtime starts, so that list sees it and the folder stays. The removal
// (worktree.Remove) then walks the folder for a repository or a checkout
// holding work beneath it, keeps the folder when the walk finds one or cannot
// read the folder whole, and otherwise deletes the folder where it is, so a
// session that starts in it after that list finds it gone.
func removeClosedSessionWorktree(root, workerDir, selfID string, liveness worktreeLivenessInputs, stderr io.Writer) bool {
	if worktreeRereadBlocksPrune(workerDir, liveness, selfID, stderr) {
		return false
	}
	err := worktree.Remove(newGitProbe(root), workerDir, true)
	var kept *worktree.NestedWorkError
	switch {
	case errors.As(err, &kept):
		fmt.Fprintf(stderr, "session reconciler: not pruning worker_dir %s: %s\n", workerDir, kept.Reason) //nolint:errcheck
		return false
	case err != nil:
		fmt.Fprintf(stderr, "session reconciler: pruning worker_dir %s: %v\n", workerDir, err) //nolint:errcheck
		return false
	}
	return true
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
// directories the session rows record that keep the folder
// (sessionRecordWorkDirs): every row, open or closed, a row that lost its
// session label included (session.Store.ListAll), so another agent whose
// folder it is keeps it while that agent has no open session. The rows are
// listed again just before the removal (removeClosedSessionWorktree), which a
// session of any name that started in the folder since the first list meets.
// Both lists read the store, not the controller's cache, which holds a row
// another process wrote only once that write's event arrives. A list that does
// not read, or reads only in part, keeps the folder.
//
// Each list reads every session row the city has kept, so its cost grows with
// the city's session history: a city that never deletes closed rows pays for
// all of them on each pruning close.
//
// From the first list through the removal it holds the city's locks on the
// closed row's session name, alias and identity
// (session.WithCitySessionIdentifierLocks), the locks a session's creator
// takes on the names it creates under. A pool slot's next session is created
// under the slot's identity, which the closed row records as its agent name
// (poolSessionCreateLockIdentifiers), so its row is in the store before the
// first list, which keeps the folder, or is created once the folder is gone,
// and the session starts in a fresh one. A lock that cannot be taken keeps
// the folder. Each comparison of the folders the rows record runs under a
// deadline (sessionRecordsBlockPruneBounded), so a lookup the disk does not
// answer keeps the folder, and the locks wait on it no longer than that
// deadline.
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
	recordedDirs := func() ([]sessionWorkDir, error) {
		rows, err := sessions.ListAll(sessionpkg.ListAllOptions{IncludeClosed: true, Live: true})
		if err != nil {
			return nil, err
		}
		if slices.ContainsFunc(rows, func(o sessionpkg.Info) bool { return o.ID == id && !o.Closed }) {
			return nil, fmt.Errorf("session %s is open again", id)
		}
		return sessionRecordWorkDirs(cityPath, cfg, info, rows), nil
	}
	names := []string{info.SessionName, info.Alias, info.AgentName}
	err = sessionpkg.WithCitySessionIdentifierLocks(cityPath, names, func() error {
		dirs, err := recordedDirs()
		if err != nil {
			return fmt.Errorf("listing the sessions: %w", err)
		}
		pruneWorktree(info, cityPath, cfg, worktreeLivenessInputs{live: collectLiveWorktreeStateFn(), sessionDirs: dirs, reread: recordedDirs}, stderr)
		return nil
	})
	if err != nil {
		fmt.Fprintf(stderr, "worker_dir prune: not pruning closed session %s: %v\n", id, err) //nolint:errcheck
	}
}
