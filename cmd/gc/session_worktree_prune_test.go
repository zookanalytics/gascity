package main

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/git"
	"github.com/gastownhall/gascity/internal/pathutil"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/testutil"
	"github.com/gastownhall/gascity/internal/worktree"
)

// livePruneAllowed is a successfully-scanned liveness snapshot that shows no
// process or session in any worktree, so the liveness gate never blocks — the
// implicit shape every prune test assumed before the gate existed. Shared by
// both the raw and session.Info prune test forms.
func livePruneAllowed() worktreeLivenessInputs {
	return worktreeLivenessInputs{live: liveWorktreeState{scanned: true}}
}

// liveAt returns a successfully-scanned liveness snapshot reporting a live
// process cwd at each given directory, normalized the way the production
// process-table scan records them.
func liveAt(dirs ...string) worktreeLivenessInputs {
	cwds := make([]string, 0, len(dirs))
	for _, d := range dirs {
		cwds = append(cwds, pathutil.NormalizePathForCompare(d))
	}
	return worktreeLivenessInputs{live: liveWorktreeState{scanned: true, cwds: cwds}}
}

// liveViaSession returns a successfully-scanned liveness snapshot with no live
// process cwd but the given working directories recorded by the open session
// id, exercising the session-dir cross-check independently of the /proc scan.
func liveViaSession(id string, dirs ...string) worktreeLivenessInputs {
	in := worktreeLivenessInputs{live: liveWorktreeState{scanned: true}}
	for _, d := range dirs {
		in.sessionDirs = append(in.sessionDirs, sessionWorkDir{sessionID: id, dir: d})
	}
	return in
}

// liveScanUnavailable is the indeterminate liveness snapshot — the process
// table could not be enumerated — which must fail closed and block every prune.
func liveScanUnavailable() worktreeLivenessInputs {
	return worktreeLivenessInputs{live: liveWorktreeState{scanned: false}}
}

// fakeGitProbe is a hand-rolled gitProbe stub. Each field controls one
// probe; worktrees and worktreeListErr answer the repository's worktree
// list; worktreeRemove controls the destructive call, and removed
// records the (path, force) of every WorktreeRemove invocation so tests
// can assert which directory the removal targeted. gitDir is the private
// git directory the prune reads worktree provenance from.
type fakeGitProbe struct {
	isRepo             bool
	gitDir             string
	gitDirErr          error
	currentBranch      string
	currentBranchErr   error
	hasUncommitted     bool
	hasUnpushed        bool
	unpushedErr        error
	statusPorcelain    string
	statusPorcelainErr error
	worktrees          []git.Worktree
	worktreeListErr    error
	worktreeRemove     func(path string, force bool) error
	removedPath        string
	removedForce       bool
	removeInvoked      bool
}

func (f *fakeGitProbe) IsRepo() bool { return f.isRepo }
func (f *fakeGitProbe) GitDir() (string, error) {
	return f.gitDir, f.gitDirErr
}

func (f *fakeGitProbe) CurrentBranch() (string, error) {
	return f.currentBranch, f.currentBranchErr
}
func (f *fakeGitProbe) HasUncommittedWork() bool { return f.hasUncommitted }
func (f *fakeGitProbe) HasUnpushedCommitsResult() (bool, error) {
	return f.hasUnpushed, f.unpushedErr
}

func (f *fakeGitProbe) StatusPorcelain() (string, error) {
	return f.statusPorcelain, f.statusPorcelainErr
}

func (f *fakeGitProbe) WorktreeList() ([]git.Worktree, error) {
	return f.worktrees, f.worktreeListErr
}

func (f *fakeGitProbe) WorktreeRemove(path string, force bool) error {
	f.removeInvoked = true
	f.removedPath = path
	f.removedForce = force
	if f.worktreeRemove != nil {
		return f.worktreeRemove(path, force)
	}
	return nil
}

// assertWorktreeStaleMarker fails the test unless workerDir contains a
// .worktree-stale marker satisfying the marker contract: the
// machine-readable header (branch=, worktree=, reason=, blocking=, at=)
// followed by a blank line and self-contained WHAT HAPPENED / WHAT TO DO
// prose, with the header preceding the prose. Shared by both the raw and
// session.Info test forms.
func assertWorktreeStaleMarker(t *testing.T, workerDir, wantBranch, wantReason string) {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(workerDir, worktreeStaleFileName))
	if err != nil {
		t.Fatalf("reading %s marker: %v", worktreeStaleFileName, err)
	}
	content := string(data)
	if !strings.Contains(content, "branch="+wantBranch) {
		t.Errorf("marker content = %q, want to contain %q", content, "branch="+wantBranch)
	}
	if !strings.Contains(content, "worktree="+workerDir) {
		t.Errorf("marker content = %q, want to contain %q", content, "worktree="+workerDir)
	}
	if !strings.Contains(content, "reason="+wantReason) {
		t.Errorf("marker content = %q, want to contain %q", content, "reason="+wantReason)
	}
	if !strings.Contains(content, "blocking=no") {
		t.Errorf("marker content = %q, want to contain %q", content, "blocking=no")
	}
	if !strings.Contains(content, "written-by=session-reconciler") {
		t.Errorf("marker content = %q, want to contain %q", content, "written-by=session-reconciler")
	}

	var atLine string
	for _, line := range strings.Split(content, "\n") {
		if strings.HasPrefix(line, "at=") {
			atLine = strings.TrimPrefix(line, "at=")
			break
		}
	}
	if atLine == "" {
		t.Errorf("marker content = %q, want an at= header line", content)
	} else if _, err := time.Parse(time.RFC3339, atLine); err != nil {
		t.Errorf("at= value %q is not RFC3339: %v", atLine, err)
	}

	if !strings.Contains(content, "WHAT HAPPENED") {
		t.Errorf("marker content = %q, want a WHAT HAPPENED section", content)
	}
	if !strings.Contains(content, "WHAT TO DO") {
		t.Errorf("marker content = %q, want a WHAT TO DO section", content)
	}
	reasonIdx := strings.Index(content, "reason=")
	whatIdx := strings.Index(content, "WHAT HAPPENED")
	if reasonIdx == -1 || whatIdx == -1 || reasonIdx > whatIdx {
		t.Errorf("marker content = %q, want header (reason=) to precede WHAT HAPPENED prose", content)
	}
}

// assertNoWorktreeStaleMarker fails the test if workerDir contains a
// .worktree-stale marker.
func assertNoWorktreeStaleMarker(t *testing.T, workerDir string) {
	t.Helper()
	if _, err := os.ReadFile(filepath.Join(workerDir, worktreeStaleFileName)); err == nil {
		t.Errorf("%s marker unexpectedly present in %s", worktreeStaleFileName, workerDir)
	} else if !os.IsNotExist(err) {
		t.Fatalf("checking %s marker: %v", worktreeStaleFileName, err)
	}
}

// pruneTestFixture wires a temp city directory, a writable worker_dir
// under .gc/worktrees with a .git marker, and a config with a rig that
// points at a separate "rig root" directory. Every probe lists the rig root
// first among its repository's worktrees unless a test says otherwise, so
// the rig root is the main worktree the prune call uses as the git -C
// target. gitDir is the worker_dir's private git directory: it holds no
// worktree provenance, so the worker_dir is an unmanaged worktree unless a
// test says otherwise.
type pruneTestFixture struct {
	t          *testing.T
	cityPath   string
	rigRoot    string
	workerDir  string
	gitDir     string
	cfg        *config.City
	probesByWD map[string]*fakeGitProbe
}

func newPruneFixture(t *testing.T) *pruneTestFixture {
	t.Helper()
	cityPath := t.TempDir()
	rigRoot := filepath.Join(cityPath, "repos", "demo")
	workerDir := filepath.Join(cityPath, ".gc", "worktrees", "demo", "polecats", "polecat-3")
	gitDir := filepath.Join(rigRoot, ".git", "worktrees", "polecat-3")

	if err := os.MkdirAll(rigRoot, 0o755); err != nil {
		t.Fatalf("mkdir rigRoot: %v", err)
	}
	if err := os.MkdirAll(workerDir, 0o755); err != nil {
		t.Fatalf("mkdir workerDir: %v", err)
	}
	if err := os.MkdirAll(gitDir, 0o755); err != nil {
		t.Fatalf("mkdir gitDir: %v", err)
	}
	// .git marker so the existence check passes; contents don't matter
	// because gitProbe is faked.
	if err := os.WriteFile(filepath.Join(workerDir, ".git"), []byte("gitdir: /fake\n"), 0o644); err != nil {
		t.Fatalf("write .git marker: %v", err)
	}

	cfg := &config.City{
		Rigs: []config.Rig{
			{Name: "demo", Path: rigRoot},
		},
	}

	fx := &pruneTestFixture{
		t:          t,
		cityPath:   cityPath,
		rigRoot:    rigRoot,
		workerDir:  workerDir,
		gitDir:     gitDir,
		cfg:        cfg,
		probesByWD: make(map[string]*fakeGitProbe),
	}

	orig := newGitProbe
	t.Cleanup(func() { newGitProbe = orig })
	newGitProbe = func(workDir string) gitProbe {
		probe, ok := fx.probesByWD[workDir]
		if !ok {
			// Default: a healthy probe. The WorktreeRemove call goes
			// through this default for the rig-root invocation.
			probe = &fakeGitProbe{isRepo: true, gitDir: fx.gitDir, worktrees: fx.repoWorktrees()}
			fx.probesByWD[workDir] = probe
		}
		return probe
	}

	return fx
}

// repoWorktrees is the worktree list of the fixture's repository: the rig
// root, its main worktree, then the worker_dir.
func (fx *pruneTestFixture) repoWorktrees() []git.Worktree {
	return []git.Worktree{{Path: fx.rigRoot}, {Path: fx.workerDir}}
}

// setProbe installs probe for workDir. A probe that names no git dir and
// no git dir error reads the fixture's provenance-free gitDir, and one that
// names no worktree list and no list error lists the fixture's repository.
func (fx *pruneTestFixture) setProbe(workDir string, probe *fakeGitProbe) {
	if probe.gitDir == "" && probe.gitDirErr == nil {
		probe.gitDir = fx.gitDir
	}
	if probe.worktrees == nil && probe.worktreeListErr == nil {
		probe.worktrees = fx.repoWorktrees()
	}
	fx.probesByWD[workDir] = probe
}

// managedPruneWorktree publishes a real managed worktree under cityPath's
// worktrees root for rig "demo", as `gc worktree ensure` does for a
// provisioner that is not the session: its provenance names owner
// "provisioner" and bead gc-work. Its checkout is clean and its HEAD is
// pushed, so every git safety gate of the prune passes and only its
// ownership can keep it. It returns the rig root and the spec the owner
// holds, BaseSHA included, which worktree.Verify accepts while the
// worktree is intact.
func managedPruneWorktree(t *testing.T, cityPath string) (string, worktree.Spec) {
	t.Helper()
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")

	rigRoot := t.TempDir()
	runGit(t, rigRoot, "clone", bare, ".")
	runGit(t, rigRoot, "config", "user.email", "test@test.com")
	runGit(t, rigRoot, "config", "user.name", "Test")
	runGit(t, rigRoot, "commit", "--allow-empty", "-m", "init")
	runGit(t, rigRoot, "push", "origin", "HEAD")
	base := strings.TrimSpace(runGit(t, rigRoot, "rev-parse", "--abbrev-ref", "HEAD"))

	root := filepath.Join(cityPath, ".gc", "worktrees", "demo")
	if err := os.MkdirAll(root, 0o755); err != nil {
		t.Fatalf("mkdir worktree root: %v", err)
	}
	spec := worktree.Spec{
		RepoDir: rigRoot, Root: root, Path: filepath.Join(root, "gc-work-g1"),
		Branch: "work/gc-work-g1", Base: base,
		BeadID: "gc-work", StoreRef: "rig:demo", Creator: "provisioner", Owner: "provisioner",
		Generation: "g1", Lifecycle: worktree.LifecycleActive,
	}
	report, err := worktree.Ensure(spec)
	if err != nil {
		t.Fatalf("Ensure managed worktree: %v", err)
	}
	spec.BaseSHA = report.Provenance.BaseSHA
	if hasUnpushed, err := git.New(spec.Path).HasUnpushedCommitsResult(); err != nil || hasUnpushed {
		t.Fatalf("test setup invalid: managed worktree must probe pushed so only ownership keeps it; unpushed=%v err=%v", hasUnpushed, err)
	}
	return rigRoot, spec
}

// assertManagedWorktreeIntact fails the test unless the owner's worktree
// still verifies against the spec the owner holds: present, registered,
// on its branch, and carrying its provenance.
func assertManagedWorktreeIntact(t *testing.T, spec worktree.Spec, stderr string) {
	t.Helper()
	if _, err := worktree.Verify(spec); err != nil {
		t.Fatalf("closing session's prune removed or damaged a worktree another owner holds: %v; stderr=%q", err, stderr)
	}
	if strings.Contains(stderr, "pruned worker_dir") {
		t.Fatalf("prune reported removing a worktree another owner holds; stderr=%q", stderr)
	}
}

func (fx *pruneTestFixture) sessionBead() beads.Bead {
	return beads.Bead{
		ID: "session-1",
		Metadata: map[string]string{
			"worker_dir":   fx.workerDir,
			"template":     "demo/polecat",
			"session_name": "demo/polecat-3",
		},
	}
}

func TestPruneAgentHomeWorktreeIfSafe_DisabledByConfig(t *testing.T) {
	fx := newPruneFixture(t)
	off := false
	fx.cfg.Daemon.AutoPruneWorkerDir = &off

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true while disabled")
	}
	if rigProbe := fx.probesByWD[fx.rigRoot]; rigProbe != nil && rigProbe.removeInvoked {
		t.Fatal("WorktreeRemove called while config disabled prune")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_NoWorkerDir(t *testing.T) {
	fx := newPruneFixture(t)
	session := fx.sessionBead()
	delete(session.Metadata, "worker_dir")

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with no worker_dir")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_LegacyWorkDirKey(t *testing.T) {
	fx := newPruneFixture(t)
	session := fx.sessionBead()
	delete(session.Metadata, "worker_dir")
	session.Metadata["work_dir"] = fx.workerDir

	probe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.workerDir, probe)
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	var stderr bytes.Buffer
	if !pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatalf("prune returned false on legacy work_dir; stderr=%s", stderr.String())
	}
	if !rigProbe.removeInvoked || rigProbe.removedPath != fx.workerDir || !rigProbe.removedForce {
		t.Fatalf("expected WorktreeRemove(%q, true) on rig root; got invoked=%v path=%q force=%v",
			fx.workerDir, rigProbe.removeInvoked, rigProbe.removedPath, rigProbe.removedForce)
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_OutsideWorktreesTree(t *testing.T) {
	fx := newPruneFixture(t)
	session := fx.sessionBead()
	outside := filepath.Join(fx.cityPath, "elsewhere", "polecat-3")
	if err := os.MkdirAll(outside, 0o755); err != nil {
		t.Fatalf("mkdir outside: %v", err)
	}
	if err := os.WriteFile(filepath.Join(outside, ".git"), []byte("gitdir: /fake\n"), 0o644); err != nil {
		t.Fatalf("write .git: %v", err)
	}
	session.Metadata["worker_dir"] = outside

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true for path outside .gc/worktrees")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_UsesConfiguredWorktreesRoot(t *testing.T) {
	fx := newPruneFixture(t)
	configuredRoot := filepath.Join(fx.cityPath, "configured-worktrees")
	configuredWorker := filepath.Join(configuredRoot, "demo", "polecats", "polecat-3")
	t.Setenv("GC_WORKTREES_DIR", configuredRoot)
	if err := os.MkdirAll(configuredWorker, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(configuredWorker, ".git"), []byte("gitdir: /fake\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	session := fx.sessionBead()
	session.Metadata["worker_dir"] = configuredWorker
	fx.setProbe(configuredWorker, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	if !pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), io.Discard) {
		t.Fatal("configured-root worktree was not pruned")
	}
	if !rigProbe.removeInvoked || rigProbe.removedPath != configuredWorker {
		t.Fatalf("WorktreeRemove path = %q, invoked=%v", rigProbe.removedPath, rigProbe.removeInvoked)
	}
}

func TestPruneAgentHomeWorktreeIfSafe_RejectsWorktreesRoot(t *testing.T) {
	fx := newPruneFixture(t)
	session := fx.sessionBead()
	wtRoot := filepath.Join(fx.cityPath, ".gc", "worktrees")
	if err := os.WriteFile(filepath.Join(wtRoot, ".git"), []byte("gitdir: /fake\n"), 0o644); err != nil {
		t.Fatalf("write .git on wtRoot: %v", err)
	}
	session.Metadata["worker_dir"] = wtRoot

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true for .gc/worktrees root itself")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_RelativeWorkerDir(t *testing.T) {
	fx := newPruneFixture(t)
	session := fx.sessionBead()
	session.Metadata["worker_dir"] = "relative/path"

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true for relative worker_dir")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_MissingDotGit(t *testing.T) {
	fx := newPruneFixture(t)
	if err := os.Remove(filepath.Join(fx.workerDir, ".git")); err != nil {
		t.Fatalf("remove .git: %v", err)
	}

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with missing .git pointer")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_NotARepo(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: false})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true when IsRepo=false")
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_HasUncommitted(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, hasUncommitted: true, currentBranch: "builder/ga-abc123"})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with uncommitted work")
	}
	if !strings.Contains(stderr.String(), "uncommitted changes") {
		t.Errorf("expected uncommitted-reason log; got %q", stderr.String())
	}
	assertWorktreeStaleMarker(t, fx.workerDir, "builder/ga-abc123", "uncommitted-work")
}

func TestPruneAgentHomeWorktreeIfSafe_HasUnpushed(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, hasUnpushed: true, currentBranch: "builder/ga-def456"})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with unpushed commits")
	}
	if !strings.Contains(stderr.String(), "unpushed commits") {
		t.Errorf("expected unpushed-reason log; got %q", stderr.String())
	}
	assertWorktreeStaleMarker(t, fx.workerDir, "builder/ga-def456", "unpushed-commits")
}

func TestPruneAgentHomeWorktreeIfSafe_UnpushedProbeError(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, unpushedErr: errors.New("boom")})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true after unpushed probe error")
	}
	if !strings.Contains(stderr.String(), "unpushed probe failed") {
		t.Errorf("expected unpushed-error log; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

// TestPruneAgentHomeWorktreeIfSafe_UnrelatedStashDoesNotBlock is a real-git
// regression test for the repo-global stash aliasing bug (ga-pyp2oh):
// `git stash list` reads refs/stash from the shared git admin dir, so its
// result used to be identical for every worktree of the same repo
// regardless of which worktree's own state was probed. pruneAgentHomeWorktreeIfSafe
// no longer probes stashes at all; this test exercises a real repo to prove
// an unrelated stash elsewhere in the shared repo never blocks reclaim.
func TestPruneAgentHomeWorktreeIfSafe_UnrelatedStashDoesNotBlock(t *testing.T) {
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")

	rigRoot := t.TempDir()
	runGit(t, rigRoot, "clone", bare, ".")
	runGit(t, rigRoot, "config", "user.email", "test@test.com")
	runGit(t, rigRoot, "config", "user.name", "Test")
	runGit(t, rigRoot, "commit", "--allow-empty", "-m", "init")
	runGit(t, rigRoot, "push", "origin", "HEAD")

	// A stash rooted at the rig root — simulating some unrelated agent
	// session having stashed work anywhere in the shared repo.
	if err := os.WriteFile(filepath.Join(rigRoot, "wip.txt"), []byte("wip"), 0o644); err != nil {
		t.Fatalf("write wip file: %v", err)
	}
	runGit(t, rigRoot, "add", "wip.txt")
	runGit(t, rigRoot, "stash")

	cityPath := t.TempDir()
	workerDir := filepath.Join(cityPath, ".gc", "worktrees", "demo", "polecat-1")
	if err := os.MkdirAll(filepath.Dir(workerDir), 0o755); err != nil {
		t.Fatalf("mkdir worktree parent: %v", err)
	}
	runGit(t, rigRoot, "worktree", "add", "-b", "polecat-1-branch", workerDir)

	// Sanity: prove the aliasing precondition. The stash created at
	// rigRoot must be visible from workerDir too, or this test proves
	// nothing about the bug.
	if out := runGit(t, workerDir, "stash", "list"); strings.TrimSpace(out) == "" {
		t.Fatalf("test setup invalid: rig-root stash not visible from workerDir — aliasing precondition not met")
	}

	cfg := &config.City{Rigs: []config.Rig{{Name: "demo", Path: rigRoot}}}
	session := beads.Bead{
		ID: "session-1",
		Metadata: map[string]string{
			"worker_dir":   workerDir,
			"template":     "demo/polecat",
			"session_name": "demo/polecat-1",
		},
	}

	var stderr bytes.Buffer
	if !pruneAgentHomeWorktreeIfSafe(session, cityPath, cfg, livePruneAllowed(), &stderr) {
		t.Fatalf("prune returned false for a clean, fully-pushed worktree merely because an unrelated stash exists elsewhere in the shared repo; stderr=%s", stderr.String())
	}
	if _, err := os.Stat(workerDir); !os.IsNotExist(err) {
		t.Errorf("workerDir %s should have been removed; stat err=%v", workerDir, err)
	}
}

// TestPruneAgentHomeWorktreeIfSafe_StashInsideWorktreeSurvivesPrune locks in
// the premise the stash-gate removal rests on (ga-pyp2oh): a stash created
// from inside the worktree being pruned is not lost when the worktree is
// removed. Stash commits live in the shared object store and are held by
// refs/stash in the shared git admin dir, neither of which
// `git worktree remove` touches — so the gate could only ever have produced
// false positives, never prevented a real loss. This test proves the stash
// entry and its full diff are both still readable from the rig root after
// the worktree directory is gone.
func TestPruneAgentHomeWorktreeIfSafe_StashInsideWorktreeSurvivesPrune(t *testing.T) {
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")

	rigRoot := t.TempDir()
	runGit(t, rigRoot, "clone", bare, ".")
	runGit(t, rigRoot, "config", "user.email", "test@test.com")
	runGit(t, rigRoot, "config", "user.name", "Test")
	runGit(t, rigRoot, "commit", "--allow-empty", "-m", "init")
	runGit(t, rigRoot, "push", "origin", "HEAD")

	cityPath := t.TempDir()
	workerDir := filepath.Join(cityPath, ".gc", "worktrees", "demo", "polecat-1")
	if err := os.MkdirAll(filepath.Dir(workerDir), 0o755); err != nil {
		t.Fatalf("mkdir worktree parent: %v", err)
	}
	runGit(t, rigRoot, "worktree", "add", "-b", "polecat-1-branch", workerDir)

	// Stash work from *inside* the worktree about to be pruned — the case
	// the removed gate nominally existed to protect. Stashing leaves the
	// worktree clean, so no other safety gate keeps it alive.
	const stashedLine = "work stashed inside the worktree"
	if err := os.WriteFile(filepath.Join(workerDir, "inside.txt"), []byte(stashedLine+"\n"), 0o644); err != nil {
		t.Fatalf("write in-worktree file: %v", err)
	}
	runGit(t, workerDir, "add", "inside.txt")
	runGit(t, workerDir, "stash")
	if out := runGit(t, workerDir, "status", "--porcelain"); strings.TrimSpace(out) != "" {
		t.Fatalf("test setup invalid: worktree not clean after stash; status=%q", out)
	}

	cfg := &config.City{Rigs: []config.Rig{{Name: "demo", Path: rigRoot}}}
	session := beads.Bead{
		ID: "session-1",
		Metadata: map[string]string{
			"worker_dir":   workerDir,
			"template":     "demo/polecat",
			"session_name": "demo/polecat-1",
		},
	}

	var stderr bytes.Buffer
	if !pruneAgentHomeWorktreeIfSafe(session, cityPath, cfg, livePruneAllowed(), &stderr) {
		t.Fatalf("prune returned false for a clean, fully-pushed worktree; stderr=%s", stderr.String())
	}
	if _, err := os.Stat(workerDir); !os.IsNotExist(err) {
		t.Fatalf("workerDir %s should have been removed; stat err=%v", workerDir, err)
	}

	// The load-bearing assertion: the stash outlived the worktree it was
	// made in, and its contents are still recoverable from the rig root.
	if out := runGit(t, rigRoot, "stash", "list"); strings.TrimSpace(out) == "" {
		t.Fatalf("stash made inside the worktree was lost when the worktree was pruned")
	}
	if out := runGit(t, rigRoot, "stash", "show", "-p"); !strings.Contains(out, stashedLine) {
		t.Fatalf("stashed content unrecoverable after prune; `git stash show -p` =\n%s", out)
	}
}

// TestPruneAgentHomeWorktreeIfSafe_LeavesManagedWorktreeOfAnotherOwner is
// the raw form of the managed-worktree ownership gate (ga-tlus3e.22): a
// pool seat the controller started inside a work bead's verified managed
// worktree records that worktree as its work dir, and closing the seat must
// not remove a worktree whose provenance names another owner.
func TestPruneAgentHomeWorktreeIfSafe_LeavesManagedWorktreeOfAnotherOwner(t *testing.T) {
	cityPath := t.TempDir()
	rigRoot, spec := managedPruneWorktree(t, cityPath)
	cfg := &config.City{Rigs: []config.Rig{{Name: "demo", Path: rigRoot}}}
	session := beads.Bead{
		ID: "session-1",
		Metadata: map[string]string{
			"work_dir":     spec.Path,
			"gc.work_dir":  spec.Path,
			"template":     "demo/worker",
			"session_name": "demo/worker-1",
		},
	}

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(session, cityPath, cfg, livePruneAllowed(), &stderr) {
		t.Fatalf("prune returned true for a managed worktree owned by %q; stderr=%s", spec.Owner, stderr.String())
	}
	assertManagedWorktreeIntact(t, spec, stderr.String())
	if !strings.Contains(stderr.String(), "managed worktree") {
		t.Errorf("expected managed-worktree refusal log; got %q", stderr.String())
	}
}

// TestPruneAgentHomeWorktreeIfSafe_RemovesThroughTheMainWorktree pins where
// the removal runs: from the main worktree the worker_dir's own worktree list
// names first, with no rig configured and a template that names none. A list
// that cannot be read, or a worker_dir that is the main worktree, keeps the
// folder.
func TestPruneAgentHomeWorktreeIfSafe_RemovesThroughTheMainWorktree(t *testing.T) {
	for _, tc := range []struct {
		name      string
		mainIsWD  bool
		listErr   error
		wantPrune bool
		wantLog   string
	}{
		{name: "the main worktree the list names first", wantPrune: true, wantLog: "pruned worker_dir"},
		{name: "an unreadable worktree list", listErr: errors.New("git worktree list failed"), wantLog: "cannot list its repository's worktrees"},
		{name: "a worker_dir that is its repository's main worktree", mainIsWD: true, wantLog: "its repository's main worktree"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newPruneFixture(t)
			fx.cfg.Rigs = nil
			main := filepath.Join(fx.cityPath, "repos", "main")
			list := []git.Worktree{{Path: main}, {Path: fx.workerDir}}
			if tc.mainIsWD {
				list = []git.Worktree{{Path: fx.workerDir}}
			}
			wdProbe := &fakeGitProbe{isRepo: true, worktrees: list, worktreeListErr: tc.listErr}
			fx.setProbe(fx.workerDir, wdProbe)
			mainProbe := &fakeGitProbe{isRepo: true}
			fx.setProbe(main, mainProbe)
			// A city-scoped agent's session, whose agent asks for the removal.
			yes := true
			fx.cfg.Agents = []config.Agent{{Name: "helper", PruneWorkerDir: &yes}}
			session := fx.sessionBead()
			session.Metadata["template"] = "helper"
			session.Metadata["session_name"] = "helper"

			var stderr bytes.Buffer
			if got := pruneAgentHomeWorktreeIfSafe(session, fx.cityPath, fx.cfg, livePruneAllowed(), &stderr); got != tc.wantPrune {
				t.Fatalf("prune returned %v, want %v; stderr=%q", got, tc.wantPrune, stderr.String())
			}
			if mainProbe.removeInvoked != tc.wantPrune || (tc.wantPrune && mainProbe.removedPath != fx.workerDir) || wdProbe.removeInvoked {
				t.Fatalf("removal: through the main worktree %v on %q, through the worker_dir %v; want %v through the main worktree alone; stderr=%q",
					mainProbe.removeInvoked, mainProbe.removedPath, wdProbe.removeInvoked, tc.wantPrune, stderr.String())
			}
			if !strings.Contains(stderr.String(), tc.wantLog) {
				t.Fatalf("stderr = %q, want it to say %q", stderr.String(), tc.wantLog)
			}
			assertNoWorktreeStaleMarker(t, fx.workerDir)
		})
	}
}

func TestPruneAgentHomeWorktreeIfSafe_RemoveFails(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	fx.setProbe(fx.rigRoot, &fakeGitProbe{
		isRepo:         true,
		worktreeRemove: func(_ string, _ bool) error { return errors.New("locked") },
	})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true when WorktreeRemove failed")
	}
	if !strings.Contains(stderr.String(), "pruning worker_dir") || !strings.Contains(stderr.String(), "locked") {
		t.Errorf("expected removal-error log; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_HappyPath(t *testing.T) {
	fx := newPruneFixture(t)
	wdProbe := &fakeGitProbe{isRepo: true}
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.workerDir, wdProbe)
	fx.setProbe(fx.rigRoot, rigProbe)

	var stderr bytes.Buffer
	if !pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatalf("prune returned false on happy path; stderr=%s", stderr.String())
	}
	if wdProbe.removeInvoked {
		t.Error("WorktreeRemove invoked on worker_dir; should be invoked on rig root only")
	}
	if !rigProbe.removeInvoked {
		t.Fatal("WorktreeRemove not invoked on rig root")
	}
	if rigProbe.removedPath != fx.workerDir {
		t.Errorf("WorktreeRemove path = %q, want %q", rigProbe.removedPath, fx.workerDir)
	}
	if !rigProbe.removedForce {
		t.Error("WorktreeRemove force flag = false, want true")
	}
	if !strings.Contains(stderr.String(), "pruned worker_dir") {
		t.Errorf("expected success log; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_NilConfig(t *testing.T) {
	fx := newPruneFixture(t)
	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, nil, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with nil cfg")
	}
}

func TestWriteWorktreeStaleMarker_UncommittedWorkListsDirtyPaths(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{
		isRepo:          true,
		hasUncommitted:  true,
		currentBranch:   "builder/ga-abc123",
		statusPorcelain: " M cmd/gc/foo.go\n?? cmd/gc/bar_test.go\n",
	})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with uncommitted work")
	}
	data, err := os.ReadFile(filepath.Join(fx.workerDir, worktreeStaleFileName))
	if err != nil {
		t.Fatalf("reading marker: %v", err)
	}
	content := string(data)
	for _, want := range []string{"Dirty paths", "cmd/gc/foo.go", "cmd/gc/bar_test.go"} {
		if !strings.Contains(content, want) {
			t.Errorf("marker content = %q, want to contain %q", content, want)
		}
	}
}

func TestWriteWorktreeStaleMarker_UnpushedCommitsGuidanceIsReasonSpecific(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, hasUnpushed: true, currentBranch: "builder/ga-def456"})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with unpushed commits")
	}
	data, err := os.ReadFile(filepath.Join(fx.workerDir, worktreeStaleFileName))
	if err != nil {
		t.Fatalf("reading marker: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "git push origin HEAD") {
		t.Errorf("marker content = %q, want unpushed-specific guidance (git push origin HEAD)", content)
	}
	// gm-shwey8: a role/session branch must never gain an upstream, and
	// push -u sets one.
	if strings.Contains(content, "push -u") || strings.Contains(content, "--set-upstream") {
		t.Errorf("marker content = %q, want no upstream-setting push (role branches must never have an upstream)", content)
	}
	if strings.Contains(content, "git stash") {
		t.Errorf("marker content = %q, want no stash guidance for unpushed-commits reason", content)
	}
}

// TestWriteWorktreeStaleMarker_UnpushedGuidanceMentionsRecoveryCommand pins
// the exact recovery command against internal/git.Git.HasUnpushedCommitsResult
// (git log HEAD --oneline --not --remotes), not the @{u}-relative form that
// ga-owvytd's own description proposes. These fleet worktrees have no
// upstream tracking configured (verified directly: `git rev-parse
// --abbrev-ref @{u}` fails with "fatal: no upstream configured" on a fresh
// builder branch), so a reader who copy-pastes "git log --oneline
// @{u}..HEAD" hits that same error instead of recovering. --not --remotes
// needs no tracking branch and matches the command the codebase's own
// unpushed-commits probe already uses.
func TestWriteWorktreeStaleMarker_UnpushedGuidanceMentionsRecoveryCommand(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, hasUnpushed: true, currentBranch: "builder/ga-def456"})

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, livePruneAllowed(), &stderr) {
		t.Fatal("prune returned true with unpushed commits")
	}
	data, err := os.ReadFile(filepath.Join(fx.workerDir, worktreeStaleFileName))
	if err != nil {
		t.Fatalf("reading marker: %v", err)
	}
	content := string(data)
	if !strings.Contains(content, "git log HEAD --oneline --not --remotes") {
		t.Errorf("marker content = %q, want the --not --remotes recovery command", content)
	}
	if strings.Contains(content, "@{u}") {
		t.Errorf("marker content = %q, want no @{u}-relative command (no upstream tracking in these worktrees)", content)
	}
}

// TestWorktreeStaleGuidance exercises worktreeStaleGuidance directly: every
// known reason code must be self-contained (WHAT HAPPENED / WHAT TO DO /
// NEVER) and reason-specific, and an unrecognized reason code must still
// fall back to guidance rather than leaving the reader with nothing.
func TestWorktreeStaleGuidance(t *testing.T) {
	cases := []struct {
		name    string
		reason  string
		dirty   string
		want    []string
		mustNot []string
	}{
		{
			name:   "uncommitted work lists dirty paths",
			reason: worktreeStaleReasonUncommittedWork,
			dirty:  " M cmd/gc/foo.go\n?? cmd/gc/bar_test.go\n",
			want:   []string{"WHAT HAPPENED", "WHAT TO DO", "NEVER", "cmd/gc/foo.go", "cmd/gc/bar_test.go", "git status --porcelain", "other than this marker"},
		},
		{
			name:   "uncommitted work with no listing still self-describes",
			reason: worktreeStaleReasonUncommittedWork,
			dirty:  "",
			want:   []string{"WHAT HAPPENED", "WHAT TO DO", "NEVER"},
		},
		{
			name:    "unpushed commits",
			reason:  worktreeStaleReasonUnpushedCommits,
			want:    []string{"WHAT HAPPENED", "WHAT TO DO", "NEVER", "git log HEAD --oneline --not --remotes", "git push origin HEAD", "cherry-pick"},
			mustNot: []string{"git stash", "@{u}", "push -u", "--set-upstream"},
		},
		{
			name:   "unknown reason falls back rather than leaving no guidance",
			reason: "some-future-reason",
			want:   []string{"WHAT HAPPENED", "WHAT TO DO", "NEVER", "some-future-reason"},
		},
	}
	// The prune runs exactly once, when the session bead closes
	// (session_reconciler.go); nothing re-enters it afterwards. No reason
	// code's guidance may therefore promise that the reconciler will retry
	// and remove the worktree once the reader has cleaned up, and every one
	// must tell the reader the marker is advisory (blocking=no in the header).
	retryPromises := []string{"retries automatically", "next reconciler pass"}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			got := worktreeStaleGuidance(c.reason, c.dirty)
			for _, want := range c.want {
				if !strings.Contains(got, want) {
					t.Errorf("worktreeStaleGuidance(%q) = %q, want to contain %q", c.reason, got, want)
				}
			}
			for _, mustNot := range c.mustNot {
				if strings.Contains(got, mustNot) {
					t.Errorf("worktreeStaleGuidance(%q) = %q, want NOT to contain %q", c.reason, got, mustNot)
				}
			}
			for _, promise := range retryPromises {
				if strings.Contains(got, promise) {
					t.Errorf("worktreeStaleGuidance(%q) = %q, want no retry promise %q (the prune is attempted once, at session close)", c.reason, got, promise)
				}
			}
			if !strings.Contains(got, "advisory") {
				t.Errorf("worktreeStaleGuidance(%q) = %q, want to tell the reader the marker is advisory", c.reason, got)
			}
		})
	}
}

// staleGuidanceSections splits guidance into the text before its NEVER
// section and the NEVER section itself, failing the test when there is none.
func staleGuidanceSections(t *testing.T, guidance string) (beforeNever, never string) {
	t.Helper()
	idx := strings.Index(guidance, "\nNEVER\n")
	if idx < 0 {
		t.Fatalf("guidance has no NEVER section: %q", guidance)
	}
	return guidance[:idx], guidance[idx:]
}

// TestWorktreeStaleGuidance_EveryBranchEndsWithMarkerRemoval pins the
// marker's lifecycle (ga-c44vk1 F2): the Go writer writes once, at session
// close, and never re-checks, so nothing but the reader clears it. Every
// branch, the unrecognized-reason fallback included, must say to remove
// the marker once resolved and that the reconciler will not do it.
func TestWorktreeStaleGuidance_EveryBranchEndsWithMarkerRemoval(t *testing.T) {
	for _, reason := range []string{
		worktreeStaleReasonUncommittedWork,
		worktreeStaleReasonUnpushedCommits,
		"some-future-reason",
	} {
		t.Run(reason, func(t *testing.T) {
			got := worktreeStaleGuidance(reason, " M a.go\n")
			beforeNever, _ := staleGuidanceSections(t, got)
			_, whatToDo, found := strings.Cut(beforeNever, "WHAT TO DO")
			if !found {
				t.Fatalf("guidance for %q has no WHAT TO DO section: %q", reason, got)
			}
			if !strings.Contains(whatToDo, "rm .worktree-stale") {
				t.Errorf("WHAT TO DO for %q = %q, want a final rm .worktree-stale step", reason, whatToDo)
			}
			if !strings.Contains(got, "does not re-check") {
				t.Errorf("guidance for %q = %q, want it to say the reconciler does not re-check the marker", reason, got)
			}
		})
	}
}

// TestWorktreeStaleGuidance_UncommittedAdviceCannotDestroyWork pins
// ga-c44vk1 F3: the reconciler promises "nothing was discarded", and the
// dirty paths may be an earlier session's work, so the advice must look
// before it acts, name paths, and forbid the wholesale commands.
func TestWorktreeStaleGuidance_UncommittedAdviceCannotDestroyWork(t *testing.T) {
	got := worktreeStaleGuidance(worktreeStaleReasonUncommittedWork, " M cmd/gc/foo.go\n?? cmd/gc/bar_test.go\n")
	beforeNever, never := staleGuidanceSections(t, got)

	for _, forbidden := range []string{"git restore .", "git add -A", "git add .", "git reset --hard", "git clean"} {
		if strings.Contains(beforeNever, forbidden) {
			t.Errorf("text before NEVER = %q, want no %q as advice", beforeNever, forbidden)
		}
		if forbidden == "git add -A" || forbidden == "git add ." {
			continue
		}
		if !strings.Contains(never, forbidden) {
			t.Errorf("NEVER section = %q, want it to forbid %q", never, forbidden)
		}
	}
	for _, want := range []string{"git diff", "git add <path>", "git restore <path>", "untracked"} {
		if !strings.Contains(beforeNever, want) {
			t.Errorf("text before NEVER = %q, want %q", beforeNever, want)
		}
	}
	if !strings.Contains(never, "earlier session") {
		t.Errorf("NEVER section = %q, want the reason: the changes may belong to an earlier session", never)
	}
	if !strings.Contains(never, "rm -rf") {
		t.Errorf("NEVER section = %q, want the existing rm -rf warning kept", never)
	}
}

// TestWorktreeStaleGuidance_UnpushedHasNoOriginFallback pins ga-c44vk1 F1:
// a rig with no origin, or a branch that must not be pushed, needs a way
// forward that is not a push.
func TestWorktreeStaleGuidance_UnpushedHasNoOriginFallback(t *testing.T) {
	got := worktreeStaleGuidance(worktreeStaleReasonUnpushedCommits, "")
	beforeNever, _ := staleGuidanceSections(t, got)
	for _, want := range []string{"no origin", "cherry-pick"} {
		if !strings.Contains(beforeNever, want) {
			t.Errorf("unpushed WHAT TO DO = %q, want %q", beforeNever, want)
		}
	}
}

// TestWorktreeStaleGuidance_KeepsStatusColumnWithLegend pins ga-c44vk1 F6:
// TrimSpace dropped the leading space of " M path", so unstaged and staged
// entries looked alike and nothing explained the letters.
func TestWorktreeStaleGuidance_KeepsStatusColumnWithLegend(t *testing.T) {
	got := worktreeStaleGuidance(worktreeStaleReasonUncommittedWork, " M cmd/gc/unstaged.go\nM  cmd/gc/staged.go\n?? cmd/gc/new.go\n")
	for _, want := range []string{
		"\n   M cmd/gc/unstaged.go\n",
		"\n  M  cmd/gc/staged.go\n",
		"\n  ?? cmd/gc/new.go\n",
		"?? untracked",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("guidance = %q, want to contain %q", got, want)
		}
	}
}

// TestWorktreeStaleGuidance_CapsDirtyPathList pins ga-c44vk1 F5: agents read
// the marker in full at session start, so thousands of dirty files must not
// become thousands of lines.
func TestWorktreeStaleGuidance_CapsDirtyPathList(t *testing.T) {
	var status strings.Builder
	for i := 0; i < 200; i++ {
		fmt.Fprintf(&status, " M dir/file%03d.go\n", i)
	}
	got := worktreeStaleGuidance(worktreeStaleReasonUncommittedWork, status.String())
	if n := strings.Count(got, "dir/file"); n > 50 {
		t.Errorf("guidance lists %d dirty paths, want at most 50", n)
	}
	for _, want := range []string{"dir/file000.go", "... and 150 more; run git status --porcelain"} {
		if !strings.Contains(got, want) {
			t.Errorf("guidance = %q, want to contain %q", got, want)
		}
	}
	if strings.Contains(got, "dir/file199.go") {
		t.Errorf("guidance lists the 200th path, want it cut by the cap")
	}

	short := worktreeStaleGuidance(worktreeStaleReasonUncommittedWork, " M a.go\n M b.go\n")
	if strings.Contains(short, "more; run") {
		t.Errorf("guidance for a short list = %q, want no truncation line", short)
	}
}

// TestWriteWorktreeStaleMarker_StatusErrorIsLoggedAndMarkerStillWritten
// pins ga-c44vk1 F4: a failed StatusPorcelain is reported on stderr instead
// of being dropped, and the marker is still written without a listing.
func TestWriteWorktreeStaleMarker_StatusErrorIsLoggedAndMarkerStillWritten(t *testing.T) {
	dir := t.TempDir()
	gp := &fakeGitProbe{
		isRepo:             true,
		currentBranch:      "builder/ga-abc123",
		statusPorcelainErr: errors.New("status exploded"),
	}
	var stderr bytes.Buffer
	writeWorktreeStaleMarker(gp, dir, worktreeStaleReasonUncommittedWork, &stderr)

	for _, want := range []string{dir, "status exploded"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr = %q, want to contain %q", stderr.String(), want)
		}
	}
	data, err := os.ReadFile(filepath.Join(dir, worktreeStaleFileName))
	if err != nil {
		t.Fatalf("marker not written after a status error: %v", err)
	}
	if !strings.Contains(string(data), "reason=uncommitted-work") || strings.Contains(string(data), "Dirty paths") {
		t.Errorf("marker = %q, want the uncommitted-work marker without a dirty-path listing", data)
	}
}

// TestWriteWorktreeStaleMarker_ReplacesPlantedSymlink pins ga-c44vk1 H1: the
// marker is written through a temp file and renamed, so a symlink planted
// at .worktree-stale is replaced rather than followed out of the worktree.
func TestWriteWorktreeStaleMarker_ReplacesPlantedSymlink(t *testing.T) {
	dir := t.TempDir()
	outside := filepath.Join(t.TempDir(), "victim.txt")
	if err := os.WriteFile(outside, []byte("precious\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	markerPath := filepath.Join(dir, worktreeStaleFileName)
	if err := os.Symlink(outside, markerPath); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}

	var stderr bytes.Buffer
	writeWorktreeStaleMarker(&fakeGitProbe{isRepo: true, currentBranch: "b"}, dir, worktreeStaleReasonUnpushedCommits, &stderr)

	if got, _ := os.ReadFile(outside); string(got) != "precious\n" {
		t.Errorf("symlink target = %q, want it untouched", got)
	}
	info, err := os.Lstat(markerPath)
	if err != nil {
		t.Fatalf("marker missing: %v", err)
	}
	if !info.Mode().IsRegular() {
		t.Errorf("marker mode = %v, want a regular file replacing the symlink", info.Mode())
	}
	if data, _ := os.ReadFile(markerPath); !strings.Contains(string(data), "reason=unpushed-commits") {
		t.Errorf("marker = %q, want the unpushed-commits marker", data)
	}
	if entries, _ := os.ReadDir(dir); len(entries) != 1 {
		t.Errorf("worktree entries = %v, want only the marker (no temp file left behind)", entries)
	}
}

func TestPruneAgentHomeWorktreeIfSafe_LivenessScanUnavailable(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveScanUnavailable(), &stderr) {
		t.Fatal("prune returned true when the liveness scan was indeterminate")
	}
	if rigProbe.removeInvoked {
		t.Error("WorktreeRemove invoked despite indeterminate liveness")
	}
	if !strings.Contains(stderr.String(), "liveness scan unavailable") {
		t.Errorf("expected fail-closed reason log; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_LiveProcessCWD(t *testing.T) {
	fx := newPruneFixture(t)
	// Clean tree — the normal resting state of a healthy agent between commits.
	// Without the liveness gate this passes every git probe and the worktree is
	// force-removed out from under the running process.
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveAt(fx.workerDir), &stderr) {
		t.Fatal("prune returned true for a worktree with a live process cwd")
	}
	if rigProbe.removeInvoked {
		t.Error("WorktreeRemove invoked on a live worktree")
	}
	if !strings.Contains(stderr.String(), "live process cwd") {
		t.Errorf("expected live-process reason log; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_LiveProcessInSubdir(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)
	subdir := filepath.Join(fx.workerDir, "internal", "build")
	if err := os.MkdirAll(subdir, 0o755); err != nil {
		t.Fatalf("mkdir subdir: %v", err)
	}

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveAt(subdir), &stderr) {
		t.Fatal("prune returned true while a process runs in a subdir of the worktree")
	}
	if rigProbe.removeInvoked {
		t.Error("WorktreeRemove invoked while a process runs under the worktree")
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_OwnRecordedSessionDirDoesNotBlockSelf(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	// The closing session's own worker_dir appears in sessionDirs. That
	// self-reference must not read as a live signal against its own worktree.
	var stderr bytes.Buffer
	if !pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveViaSession(fx.sessionBead().ID, fx.workerDir), &stderr) {
		t.Fatalf("prune skipped a clean worktree whose only session-dir signal was its own retired session; log: %q", stderr.String())
	}
	if !rigProbe.removeInvoked {
		t.Error("WorktreeRemove not invoked for a prunable worktree")
	}
}

func TestPruneAgentHomeWorktreeIfSafe_OtherSessionNestedDirBlocks(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	// A different open session records a directory strictly beneath the
	// worktree (a nested tree it is working in). That is not the retired
	// session's own dir, so it is not self-filtered and still blocks removal.
	nested := filepath.Join(fx.workerDir, "nested")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatalf("mkdir nested: %v", err)
	}
	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveViaSession("session-2", nested), &stderr) {
		t.Fatal("prune returned true while a different open session works beneath the worktree")
	}
	if rigProbe.removeInvoked {
		t.Error("WorktreeRemove invoked while a different open session works beneath the worktree")
	}
	if want := "open session session-2 records " + nested + ", which lies inside it"; !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr = %q, want it to name the open session and the folder it records: %q", stderr.String(), want)
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_OtherSessionSameDirBlocks(t *testing.T) {
	fx := newPruneFixture(t)
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	// A different open session records the retired session's worker_dir
	// itself, as the next session in the same pool slot does. Only the
	// retired session's own entries are dropped, so the other session's
	// identical entry still blocks removal.
	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveViaSession("session-2", fx.workerDir), &stderr) {
		t.Fatal("prune returned true while a different open session records the same worktree")
	}
	if rigProbe.removeInvoked {
		t.Error("WorktreeRemove invoked while a different open session records the same worktree")
	}
	if want := "open session session-2 records it as " + fx.workerDir; !strings.Contains(stderr.String(), want) {
		t.Errorf("stderr = %q, want it to name the open session and the folder it records: %q", stderr.String(), want)
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

func TestPruneAgentHomeWorktreeIfSafe_LiveTakesPrecedenceOverGitState(t *testing.T) {
	fx := newPruneFixture(t)
	// Uncommitted work AND a live process. Liveness is checked first, so the
	// worktree is refused as live and no .worktree-stale marker is written into
	// the tree the live process is using.
	fx.setProbe(fx.workerDir, &fakeGitProbe{isRepo: true, hasUncommitted: true, currentBranch: "builder/ga-live1"})
	rigProbe := &fakeGitProbe{isRepo: true}
	fx.setProbe(fx.rigRoot, rigProbe)

	var stderr bytes.Buffer
	if pruneAgentHomeWorktreeIfSafe(fx.sessionBead(), fx.cityPath, fx.cfg, liveAt(fx.workerDir), &stderr) {
		t.Fatal("prune returned true for a live worktree")
	}
	if !strings.Contains(stderr.String(), "live process cwd") {
		t.Errorf("expected live reason to win over git-state; got %q", stderr.String())
	}
	if strings.Contains(stderr.String(), "uncommitted") {
		t.Errorf("git-state probe ran before liveness; got %q", stderr.String())
	}
	assertNoWorktreeStaleMarker(t, fx.workerDir)
}

// cliPruneCity is a city for the worker_dir prune of the session close and
// prune commands: rig "demo" is a real repository whose HEAD is pushed to its
// origin and which ignores the worktrees folders made inside its worktrees,
// and agent demo/helper sets nothing. Its worktrees live under the city's
// worktrees root, so every git safety gate of the prune passes on a clean one.
type cliPruneCity struct {
	t        *testing.T
	cityDir  string
	rigRoot  string
	helperWT string // the folder each helper session's worktree sits under
	store    beads.Store
}

func newCLIPruneCity(t *testing.T) *cliPruneCity {
	t.Helper()
	origScan := collectLiveWorktreeStateFn
	collectLiveWorktreeStateFn = func() liveWorktreeState { return liveWorktreeState{scanned: true} }
	t.Cleanup(func() { collectLiveWorktreeStateFn = origScan })

	c := &cliPruneCity{t: t, cityDir: t.TempDir(), rigRoot: filepath.Join(t.TempDir(), "demo")}
	c.helperWT = filepath.Join(c.cityDir, ".gc", "worktrees", "demo", "helper")
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")
	if err := os.MkdirAll(c.rigRoot, 0o755); err != nil {
		t.Fatalf("mkdir rig root: %v", err)
	}
	runGit(t, c.rigRoot, "clone", bare, ".")
	runGit(t, c.rigRoot, "config", "user.email", "test@test.com")
	runGit(t, c.rigRoot, "config", "user.name", "Test")
	runGit(t, c.rigRoot, "commit", "--allow-empty", "-m", "init")
	runGit(t, c.rigRoot, "push", "origin", "HEAD")
	if err := os.WriteFile(filepath.Join(c.rigRoot, ".git", "info", "exclude"), []byte("worktrees/\n"), 0o644); err != nil {
		t.Fatalf("write info/exclude: %v", err)
	}
	writePhase0InterfaceCity(t, c.cityDir, fmt.Sprintf(`[workspace]
name = "test-city"

[beads]
provider = "file"

[[rigs]]
name = "demo"
path = %q

[[agent]]
name = "helper"
dir = "demo"
start_command = "true"
`, c.rigRoot))
	t.Setenv("GC_CITY", c.cityDir)
	t.Setenv("GC_DIR", t.TempDir())
	t.Setenv("GC_BEADS", "file")
	t.Setenv("GC_SESSION", "fake")
	store, err := openCityStoreAt(c.cityDir)
	if err != nil {
		t.Fatalf("openCityStoreAt: %v", err)
	}
	c.store = store
	return c
}

// worktree adds a detached worktree of the rig at path.
func (c *cliPruneCity) worktree(path string) string {
	c.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		c.t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	runGit(c.t, c.rigRoot, "worktree", "add", "--detach", path)
	return path
}

// session creates a manual helper session working in dir, with meta added.
func (c *cliPruneCity) session(name, dir string, meta map[string]string) beads.Bead {
	c.t.Helper()
	return c.sessionIn(c.store, name, dir, meta)
}

// sessionIn is session, written through store.
func (c *cliPruneCity) sessionIn(store beads.Store, name, dir string, meta map[string]string) beads.Bead {
	c.t.Helper()
	m := map[string]string{"session_name": name, "template": "demo/helper", "session_origin": "manual", "work_dir": dir}
	maps.Copy(m, meta)
	b, err := store.Create(beads.Bead{Title: name, Type: sessionpkg.BeadType, Labels: []string{sessionpkg.LabelSession}, Metadata: m})
	if err != nil {
		c.t.Fatalf("create session %s: %v", name, err)
	}
	return b
}

// assertFolder fails unless dir exists exactly when stays says it does.
func assertFolder(t *testing.T, dir string, stays bool, stderr string) {
	t.Helper()
	_, err := os.Stat(dir)
	if gone := errors.Is(err, os.ErrNotExist); gone == stays {
		t.Fatalf("%s gone = %v, want stays = %v; stderr=%q", dir, gone, stays, stderr)
	}
}

// TestReclaimClosedWorkerDirKeepsAFolderHoldingNestedWork runs the prune over
// a real clean and pushed worktree of the rig whose ignored worktrees/ folder
// holds a repository or a worktree of another repository, which the rig's
// repository does not list. Work no other repository has keeps the folder and
// stays: a bare clone or a clone holding a commit found nowhere else, or a
// worktree with uncommitted changes. So does a clean worktree gc worktree
// ensure provisioned, whose path check reads only its own repository's
// worktrees, and which stays intact. A clean worktree no provisioner owns lets
// the folder go.
func TestReclaimClosedWorkerDirKeepsAFolderHoldingNestedWork(t *testing.T) {
	type nestedCase struct {
		name    string
		work    testutil.NestedWork // work planted at the nested path, if any
		managed bool                // a clean worktree gc worktree ensure provisioned
		stays   bool
	}
	cases := []nestedCase{
		{name: "a clean worktree of another repository"},
		{name: "a clean worktree provisioned by gc worktree ensure", managed: true, stays: true},
	}
	for _, work := range testutil.AllNestedWork {
		cases = append(cases, nestedCase{name: string(work), work: work, stays: true})
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newCLIPruneCity(t)
			dir := c.worktree(filepath.Join(c.helperWT, "outer"))
			root := filepath.Join(dir, "worktrees")
			nested := filepath.Join(root, "other-change")
			var intact func(testing.TB)
			var spec worktree.Spec
			switch {
			case tc.work != "":
				intact = testutil.PlantNestedWork(t, nested, tc.work)
			case tc.managed:
				other := pushedOtherRepository(t)
				if err := os.MkdirAll(root, 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", root, err)
				}
				spec = worktree.Spec{
					RepoDir: other, Root: root, Path: nested, Branch: "work/other-change",
					Base:   strings.TrimSpace(runGit(t, other, "rev-parse", "--abbrev-ref", "HEAD")),
					BeadID: "gc-work", StoreRef: "rig:other", Creator: "provisioner", Owner: "provisioner",
					Generation: "g1", Lifecycle: worktree.LifecycleActive,
				}
				report, err := worktree.Ensure(spec)
				if err != nil {
					t.Fatalf("Ensure managed worktree: %v", err)
				}
				spec.BaseSHA = report.Provenance.BaseSHA
			default:
				other := pushedOtherRepository(t)
				if err := os.MkdirAll(root, 0o755); err != nil {
					t.Fatalf("mkdir %s: %v", root, err)
				}
				runGit(t, other, "worktree", "add", "--detach", nested)
			}
			row := c.session("helper-outer", dir, nil)
			if err := c.store.Close(row.ID); err != nil {
				t.Fatalf("Close(%s): %v", row.ID, err)
			}
			cfg, err := loadCityConfig(c.cityDir)
			if err != nil {
				t.Fatalf("loadCityConfig: %v", err)
			}

			var stderr bytes.Buffer
			helperPrunes(t, cfg)
			reclaimClosedWorkerDir(sessionFrontDoor(c.store), row.ID, c.cityDir, cfg, &stderr)
			assertFolder(t, dir, tc.stays, stderr.String())
			if intact != nil {
				intact(t)
			}
			if tc.managed {
				assertManagedWorktreeIntact(t, spec, stderr.String())
			}
		})
	}
}

// pushedOtherRepository returns a clone of a bare repository with one commit
// pushed back to it: a repository other than the rig's, whose worktrees hold
// no commit only they reach.
func pushedOtherRepository(t *testing.T) string {
	t.Helper()
	bare := t.TempDir()
	runGit(t, bare, "init", "--bare")
	other := t.TempDir()
	runGit(t, other, "clone", bare, ".")
	runGit(t, other, "config", "user.email", "test@test.com")
	runGit(t, other, "config", "user.name", "Test")
	runGit(t, other, "commit", "--allow-empty", "-m", "init")
	runGit(t, other, "push", "origin", "HEAD")
	return other
}

// TestReclaimClosedWorkerDirKeepsAFolderALabelLostSessionRecords runs
// the prune of a closed session whose record asks for it over a real clean and
// pushed worktree: an open session row that records the same folder keeps it,
// a suspended row that lost its session label included, and with no such row
// the folder goes.
func TestReclaimClosedWorkerDirKeepsAFolderALabelLostSessionRecords(t *testing.T) {
	for _, tc := range []struct {
		name   string
		shared bool
	}{
		{name: "a label-lost open session records the folder", shared: true},
		{name: "no other session records it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCLIPruneCity(t)
			dir := c.worktree(filepath.Join(c.helperWT, "shared"))
			row := c.session("helper-old", dir, nil)
			if tc.shared {
				if _, err := c.store.Create(beads.Bead{Title: "helper-new", Type: sessionpkg.BeadType, Metadata: map[string]string{
					"session_name": "helper-new", "template": "demo/helper", "state": "suspended", "work_dir": dir,
				}}); err != nil {
					t.Fatalf("create the label-lost session: %v", err)
				}
			}
			if err := c.store.Close(row.ID); err != nil {
				t.Fatalf("Close(%s): %v", row.ID, err)
			}
			cfg, err := loadCityConfig(c.cityDir)
			if err != nil {
				t.Fatalf("loadCityConfig: %v", err)
			}

			var stderr bytes.Buffer
			helperPrunes(t, cfg)
			reclaimClosedWorkerDir(sessionFrontDoor(c.store), row.ID, c.cityDir, cfg, &stderr)
			assertFolder(t, dir, tc.shared, stderr.String())
		})
	}
}

// TestReclaimClosedWorkerDirRemovesACityScopedSessionsFolder runs the
// prune of a closed session of a city-scoped agent, whose template names no
// rig, over a real clean and pushed worktree whose record asks for the
// removal: the folder goes, through the repository the worktree belongs to,
// which no longer lists it.
func TestReclaimClosedWorkerDirRemovesACityScopedSessionsFolder(t *testing.T) {
	c := newCLIPruneCity(t)
	dir := c.worktree(filepath.Join(c.helperWT, "city-helper"))
	row := c.session("city-helper", dir, map[string]string{"template": "helper"})
	if err := c.store.Close(row.ID); err != nil {
		t.Fatalf("Close(%s): %v", row.ID, err)
	}
	cfg, err := loadCityConfig(c.cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	yes := true
	cfg.Agents = []config.Agent{{Name: "helper", PruneWorkerDir: &yes}}

	var stderr bytes.Buffer
	reclaimClosedWorkerDir(sessionFrontDoor(c.store), row.ID, c.cityDir, cfg, &stderr)
	assertFolder(t, dir, false, stderr.String())
	if list := runGit(t, c.rigRoot, "worktree", "list", "--porcelain"); strings.Contains(list, filepath.Base(dir)) {
		t.Fatalf("the repository still lists the removed worktree:\n%s", list)
	}
}

// helperPrunes sets the rig's helper agent's prune_worker_dir in cfg, as a
// pack that turns the removal on for a hand-started agent does.
func helperPrunes(t *testing.T, cfg *config.City) {
	t.Helper()
	yes := true
	for i := range cfg.Agents {
		if cfg.Agents[i].Name == "helper" {
			cfg.Agents[i].PruneWorkerDir = &yes
			return
		}
	}
	t.Fatal("the city has no helper agent")
}

// TestReclaimClosedWorkerDirKeepsTheFolderWhenTheRowsDoNotRead pins that the
// session-close step fails closed when it cannot list the session rows: it
// cannot tell whether another session records the folder, so the folder stays.
func TestReclaimClosedWorkerDirKeepsTheFolderWhenTheRowsDoNotRead(t *testing.T) {
	c := newCLIPruneCity(t)
	dir := c.worktree(filepath.Join(c.helperWT, "unlisted"))
	row := c.session("helper-unlisted", dir, nil)
	if err := c.store.Close(row.ID); err != nil {
		t.Fatalf("Close(%s): %v", row.ID, err)
	}
	cfg, err := loadCityConfig(c.cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	helperPrunes(t, cfg)

	var stderr bytes.Buffer
	reclaimClosedWorkerDir(sessionFrontDoor(failingListStore{c.store}), row.ID, c.cityDir, cfg, &stderr)
	assertFolder(t, dir, true, stderr.String())
	if !strings.Contains(stderr.String(), "listing the sessions") {
		t.Fatalf("stderr = %q, want it to say the sessions did not list", stderr.String())
	}
}

// keeperRow creates a session row of agent demo/keeper, an agent other than
// the helper slots, that records dir as its folder, and closes it unless open
// is set.
func (c *cliPruneCity) keeperRow(dir string, open bool) beads.Bead {
	c.t.Helper()
	row := c.session("keeper", dir, map[string]string{"agent_name": "demo/keeper", "template": "demo/keeper"})
	if !open {
		if err := c.store.Close(row.ID); err != nil {
			c.t.Fatalf("Close(%s): %v", row.ID, err)
		}
	}
	return row
}

// reclaimHelperSlot creates a session of the helper slot demo/helper-1 working
// in dir, closes it, and runs the prune of that close with the helper agent
// pruning its folder, returning what the prune logged.
func (c *cliPruneCity) reclaimHelperSlot(dir string) string {
	c.t.Helper()
	row := c.session("helper-1", dir, map[string]string{"agent_name": "demo/helper-1"})
	if err := c.store.Close(row.ID); err != nil {
		c.t.Fatalf("Close(%s): %v", row.ID, err)
	}
	cfg, err := loadCityConfig(c.cityDir)
	if err != nil {
		c.t.Fatalf("loadCityConfig: %v", err)
	}
	helperPrunes(c.t, cfg)
	var stderr bytes.Buffer
	reclaimClosedWorkerDir(sessionFrontDoor(c.store), row.ID, c.cityDir, cfg, &stderr)
	return stderr.String()
}

// plantIgnoredFile writes a file in dir that the rig's repository ignores, as
// build output or a cache is, and returns its path. git status does not list
// it, so it keeps no folder by itself.
func plantIgnoredFile(t *testing.T, dir string) string {
	t.Helper()
	path := filepath.Join(dir, "worktrees", "build-output")
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte("cache\n"), 0o644); err != nil {
		t.Fatalf("write %s: %v", path, err)
	}
	return path
}

// volumeTakesForOne reports whether the volume under t's temporary folders
// takes alt for the name of a folder made there as name, asking the disk as
// the prune's guard does. A volume that folds letter case or Unicode forms,
// such as macOS's default APFS, takes such a spelling for the folder. One that
// does not, such as Linux's default ext4, has nothing under it.
func volumeTakesForOne(t *testing.T, name, alt string) bool {
	t.Helper()
	parent := t.TempDir()
	if err := os.Mkdir(filepath.Join(parent, name), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", name, err)
	}
	want, err := os.Stat(filepath.Join(parent, name))
	if err != nil {
		t.Fatalf("stat %s: %v", name, err)
	}
	got, err := os.Stat(filepath.Join(parent, alt))
	return err == nil && os.SameFile(want, got)
}

// TestReclaimClosedWorkerDirKeepsAFolderAnotherAgentsSessionRecords runs the
// prune of a helper slot's close over a real clean and pushed worktree that a
// session row of another agent also records, open or closed, under each name
// that can reach the same folder. The folder stays, with the files git ignores
// in it, and the prune names the row that keeps it, wherever the disk takes
// the name for the folder: the same work_dir, a session made by hand under
// another alias, another letter case or another Unicode form of the name on a
// volume that folds them, and a folder inside it. A folder beside it, or a
// closed row's folder that no longer exists, lets the folder go, and so does a
// spelling the volume takes for another folder.
func TestReclaimClosedWorkerDirKeepsAFolderAnotherAgentsSessionRecords(t *testing.T) {
	foldsCase := volumeTakesForOne(t, "probe-shared", "PROBE-SHARED")
	foldsUnicode := volumeTakesForOne(t, "probe-caf\u00e9", "probe-cafe\u0301")
	for _, tc := range []struct {
		name string
		// folder is the closing slot's folder under the helpers' folder.
		folder string
		// record makes the folder the other row records from the slot's
		// folder dir.
		record func(t *testing.T, dir string) string
		open   bool
		manual bool
		stays  bool
		// keep is the end of the keep line, given the folder the row records.
		keep func(recorded string) string
	}{
		{
			name: "a closed row records the same work_dir", folder: "shared",
			record: func(_ *testing.T, dir string) string { return dir }, stays: true,
			keep: func(recorded string) string { return "records it as " + recorded },
		},
		{
			name: "a session made by hand under another alias records it", folder: "shared",
			record: func(_ *testing.T, dir string) string { return dir }, manual: true, stays: true,
			keep: func(recorded string) string { return "records it as " + recorded },
		},
		{
			name: "a closed row records another letter case", folder: "shared",
			record: func(_ *testing.T, dir string) string { return filepath.Join(filepath.Dir(dir), "SHARED") }, stays: foldsCase,
			keep: func(recorded string) string { return "records it as " + recorded },
		},
		{
			name: "an open row records another letter case", folder: "shared",
			record: func(_ *testing.T, dir string) string { return filepath.Join(filepath.Dir(dir), "SHARED") }, open: true, stays: foldsCase,
			keep: func(recorded string) string { return "records it as " + recorded },
		},
		{
			name: "a closed row records another Unicode form", folder: "caf\u00e9",
			record: func(_ *testing.T, dir string) string { return filepath.Join(filepath.Dir(dir), "cafe\u0301") }, stays: foldsUnicode,
			keep: func(recorded string) string { return "records it as " + recorded },
		},
		{
			name: "a closed row records a folder inside it", folder: "outer",
			record: func(t *testing.T, dir string) string {
				inside := filepath.Join(dir, "worktrees", "keeper")
				plantIgnoredFile(t, inside)
				return inside
			}, stays: true,
			keep: func(recorded string) string { return "records " + recorded + ", which lies inside it" },
		},
		{
			name: "a closed row records a folder beside it", folder: "own",
			record: func(t *testing.T, dir string) string {
				beside := filepath.Join(filepath.Dir(dir), "keeper")
				plantIgnoredFile(t, beside)
				return beside
			},
		},
		{
			name: "a closed row records a folder inside it that no longer exists", folder: "outer",
			record: func(_ *testing.T, dir string) string { return filepath.Join(dir, "worktrees", "gone") },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCLIPruneCity(t)
			dir := c.worktree(filepath.Join(c.helperWT, tc.folder))
			ignored := plantIgnoredFile(t, dir)
			recorded := tc.record(t, dir)
			var other beads.Bead
			if tc.manual {
				other = c.session("helper-by-hand", recorded, map[string]string{"alias": "helper-by-hand", "agent_name": "helper-by-hand"})
				if err := c.store.Close(other.ID); err != nil {
					t.Fatalf("Close(%s): %v", other.ID, err)
				}
			} else {
				other = c.keeperRow(recorded, tc.open)
			}

			stderr := c.reclaimHelperSlot(dir)
			assertFolder(t, dir, tc.stays, stderr)
			if !tc.stays {
				return
			}
			if _, err := os.Stat(ignored); err != nil {
				t.Fatalf("the ignored file %s did not survive the close: %v; stderr=%q", ignored, err, stderr)
			}
			state := "closed"
			if tc.open {
				state = "open"
			}
			want := fmt.Sprintf("not pruning worker_dir %s: %s session %s of agent %s %s", dir, state, other.ID, other.Metadata["agent_name"], tc.keep(recorded))
			if !strings.Contains(stderr, want) {
				t.Fatalf("stderr = %q, want the keep line naming the folder and the row: %q", stderr, want)
			}
		})
	}
}

// TestReclaimClosedWorkerDirKeepsAFolderReachedThroughAHandMadeLink runs the
// prune through a link made by hand, demo/worker-12 -> demo/shared, which
// makes worker-12's folder demo/worker-12/job the folder keeper records as
// demo/shared/job. Closing worker-12's session, while keeper has no open
// session, leaves keeper's folder and the files git ignores in it, and the
// prune names keeper's row. With no row of keeper's, the prune removes the
// folder through the link.
func TestReclaimClosedWorkerDirKeepsAFolderReachedThroughAHandMadeLink(t *testing.T) {
	for _, tc := range []struct {
		name   string
		keeper bool
	}{
		{name: "keeper's closed row records the folder", keeper: true},
		{name: "no other session records it"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCLIPruneCity(t)
			demo := filepath.Join(c.cityDir, ".gc", "worktrees", "demo")
			keeperDir := c.worktree(filepath.Join(demo, "shared", "job"))
			ignored := plantIgnoredFile(t, keeperDir)
			if err := os.Symlink(filepath.Join(demo, "shared"), filepath.Join(demo, "worker-12")); err != nil {
				t.Fatalf("link worker-12 to shared: %v", err)
			}
			var keeper beads.Bead
			if tc.keeper {
				keeper = c.keeperRow(keeperDir, false)
			}

			stderr := c.reclaimHelperSlot(filepath.Join(demo, "worker-12", "job"))
			assertFolder(t, keeperDir, tc.keeper, stderr)
			if !tc.keeper {
				return
			}
			if _, err := os.Stat(ignored); err != nil {
				t.Fatalf("keeper's ignored file %s did not survive the close: %v; stderr=%q", ignored, err, stderr)
			}
			if want := "closed session " + keeper.ID + " of agent demo/keeper records it as " + keeperDir; !strings.Contains(stderr, want) {
				t.Fatalf("stderr = %q, want the keep line naming keeper's row: %q", stderr, want)
			}
		})
	}
}

// TestReclaimClosedWorkerDirSetsTheSlotsOwnHistoryAside runs the prune of a
// pool slot's close over a real clean and pushed worktree that the slot's
// earlier sessions also record, closed: the slot's own history does not keep
// its folder, so it goes. A closed session of the named session on the same
// template is another agent's, so it keeps the folder.
func TestReclaimClosedWorkerDirSetsTheSlotsOwnHistoryAside(t *testing.T) {
	for _, tc := range []struct {
		name  string
		named bool
	}{
		{name: "the slot's earlier sessions record it"},
		{name: "a closed named session on the same template records it", named: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newCLIPruneCity(t)
			dir := c.worktree(filepath.Join(c.helperWT, "helper-1"))
			slot := map[string]string{"agent_name": "demo/helper-1", "pool_managed": "true", "pool_slot": "1"}
			var rows []beads.Bead
			for _, name := range []string{"helper-1-first", "helper-1-second", "helper-1"} {
				rows = append(rows, c.session(name, dir, maps.Clone(slot)))
			}
			var named beads.Bead
			if tc.named {
				named = c.session("helper", dir, map[string]string{
					"agent_name": "demo/helper", "session_origin": "named", sessionpkg.NamedSessionMetadataKey: "true",
				})
				rows = append(rows, named)
			}
			for _, row := range rows {
				if err := c.store.Close(row.ID); err != nil {
					t.Fatalf("Close(%s): %v", row.ID, err)
				}
			}
			cfg, err := loadCityConfig(c.cityDir)
			if err != nil {
				t.Fatalf("loadCityConfig: %v", err)
			}

			var stderr bytes.Buffer
			reclaimClosedWorkerDir(sessionFrontDoor(c.store), rows[2].ID, c.cityDir, cfg, &stderr)
			assertFolder(t, dir, tc.named, stderr.String())
			if want := "closed session " + named.ID + " of agent demo/helper records it as " + dir; tc.named && !strings.Contains(stderr.String(), want) {
				t.Fatalf("stderr = %q, want the keep line naming the named session's row: %q", stderr.String(), want)
			}
		})
	}
}

// TestReclaimClosedWorkerDirPrunesBehindALinkedWorktreesRoot runs the prune of
// a helper slot's close in a city whose whole worktrees folder is a link to
// another disk's folder, while another agent's closed row records a folder
// beside the slot's under the same root: the slot's folder still goes.
func TestReclaimClosedWorkerDirPrunesBehindALinkedWorktreesRoot(t *testing.T) {
	c := newCLIPruneCity(t)
	if err := os.Symlink(t.TempDir(), filepath.Join(c.cityDir, ".gc", "worktrees")); err != nil {
		t.Fatalf("link the worktrees folder: %v", err)
	}
	dir := c.worktree(filepath.Join(c.helperWT, "helper-1"))
	beside := filepath.Join(c.helperWT, "keeper")
	plantIgnoredFile(t, beside)
	c.keeperRow(beside, false)

	stderr := c.reclaimHelperSlot(dir)
	assertFolder(t, dir, false, stderr)
	assertFolder(t, beside, true, stderr)
}

// TestReclaimClosedWorkerDirKeepsTheFolderWhenARecordedFolderCannotBeRead pins
// that the prune fails closed on a folder another session records that the
// disk cannot answer for, here one behind a link loop: it cannot tell whether
// that folder is the slot's, so the slot's folder stays and the prune names
// the row.
func TestReclaimClosedWorkerDirKeepsTheFolderWhenARecordedFolderCannotBeRead(t *testing.T) {
	c := newCLIPruneCity(t)
	dir := c.worktree(filepath.Join(c.helperWT, "helper-1"))
	loops := t.TempDir()
	if err := os.Symlink(filepath.Join(loops, "b"), filepath.Join(loops, "a")); err != nil {
		t.Fatalf("link a to b: %v", err)
	}
	if err := os.Symlink(filepath.Join(loops, "a"), filepath.Join(loops, "b")); err != nil {
		t.Fatalf("link b to a: %v", err)
	}
	recorded := filepath.Join(loops, "a", "job")
	keeper := c.keeperRow(recorded, false)

	stderr := c.reclaimHelperSlot(dir)
	assertFolder(t, dir, true, stderr)
	if want := "comparing " + recorded + ", which closed session " + keeper.ID + " of agent demo/keeper records"; !strings.Contains(stderr, want) || !strings.Contains(stderr, "(failing closed)") {
		t.Fatalf("stderr = %q, want it to fail closed naming the row and its folder: %q", stderr, want)
	}
}

// TestReclaimClosedWorkerDirKeepsTheFolderWhenARecordedFolderDoesNotAnswer
// pins the deadline on the prune's comparison of the folders other sessions
// record. The disk does not answer a read of the folder another agent's closed
// row records, as an automount can leave a lookup waiting, until the test
// ends. The prune keeps the slot's folder once recordedFolderCompareTimeout
// passes, says so, and returns while that read still waits. So the locks the
// slot's next session is created under are free, and another slot's close
// removes its folder.
func TestReclaimClosedWorkerDirKeepsTheFolderWhenARecordedFolderDoesNotAnswer(t *testing.T) {
	c := newCLIPruneCity(t)
	cfg, err := loadCityConfig(c.cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	helperPrunes(t, cfg)
	keeperDir := filepath.Join(c.helperWT, "keeper")
	if err := os.MkdirAll(keeperDir, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", keeperDir, err)
	}
	c.keeperRow(keeperDir, false)
	resolvedKeeper, err := filepath.EvalSymlinks(keeperDir)
	if err != nil {
		t.Fatalf("resolve %s: %v", keeperDir, err)
	}

	// The first read of keeper's folder waits until the test ends.
	waiting, answer := make(chan struct{}), make(chan struct{})
	var first sync.Once
	origStat, origTimeout := recordedFolderStat, recordedFolderCompareTimeout
	t.Cleanup(func() { recordedFolderStat, recordedFolderCompareTimeout = origStat, origTimeout })
	t.Cleanup(func() { close(answer) })
	recordedFolderStat = func(path string) (os.FileInfo, error) {
		hold := false
		if path == resolvedKeeper {
			first.Do(func() { hold = true })
		}
		if hold {
			close(waiting)
			<-answer
		}
		return os.Stat(path)
	}
	// The deadline is what this test pins, and the held read decides its race.
	recordedFolderCompareTimeout = 100 * time.Millisecond

	dir := c.worktree(filepath.Join(c.helperWT, "helper-1"))
	row := c.session("helper-1", dir, map[string]string{"agent_name": "demo/helper-1"})
	if err := c.store.Close(row.ID); err != nil {
		t.Fatalf("Close(%s): %v", row.ID, err)
	}
	var stderr bytes.Buffer
	returned := make(chan struct{})
	go func() {
		defer close(returned)
		reclaimClosedWorkerDir(sessionFrontDoor(c.store), row.ID, c.cityDir, cfg, &stderr)
	}()
	awaitClose(t, waiting, "the prune's read of keeper's folder")
	awaitClose(t, returned, "the prune's return while its read of keeper's folder waits")
	assertFolder(t, dir, true, stderr.String())
	if want := "not pruning worker_dir " + dir + ": comparing the folders other sessions record did not finish within 100ms (failing closed)"; !strings.Contains(stderr.String(), want) {
		t.Fatalf("stderr = %q, want the deadline's keep line %q", stderr.String(), want)
	}

	const template, slot = "demo/helper", "demo/helper-1"
	identifiers, err := derivePoolSessionIdentifiers(cfg, template, poolSessionCreateIdentity{AgentName: slot, Slot: 1, TransientSlot: true}, "")
	if err != nil {
		t.Fatalf("derivePoolSessionIdentifiers: %v", err)
	}
	lockIDs := poolSessionCreateLockIdentifiers(identifiers, slot, "")
	for _, id := range lockIDs {
		locked, err := citySessionIdentifierLockHeld(c.cityDir, id)
		if err != nil {
			t.Fatalf("probing the lock on %s: %v", id, err)
		}
		if locked {
			t.Fatalf("the lock on %s is held while the read of keeper's folder waits", id)
		}
	}

	// The other slot's comparison answers, so its deadline races a goroutine
	// and takes the floor for such a timer.
	recordedFolderCompareTimeout = testutil.GoroutineRaceTimeout
	other := c.worktree(filepath.Join(c.helperWT, "helper-2"))
	otherRow := c.session("helper-2", other, map[string]string{"agent_name": "demo/helper-2"})
	if err := c.store.Close(otherRow.ID); err != nil {
		t.Fatalf("Close(%s): %v", otherRow.ID, err)
	}
	var otherStderr bytes.Buffer
	reclaimClosedWorkerDir(sessionFrontDoor(c.store), otherRow.ID, c.cityDir, cfg, &otherStderr)
	assertFolder(t, other, false, otherStderr.String())
}

// TestRecordedFolderProbeRemembersAMissingFolder pins the probe's bound on a
// city's history: the first folder it finds missing records the shallowest
// missing folder above it, and every folder beneath that one answers apart
// without another lookup, as the rows of a previous host's home do.
func TestRecordedFolderProbeRemembersAMissingFolder(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	if err := os.Mkdir(target, 0o755); err != nil {
		t.Fatalf("mkdir target: %v", err)
	}
	probe, err := newRecordedFolderProbe(target)
	if err != nil {
		t.Fatalf("newRecordedFolderProbe: %v", err)
	}
	gone := filepath.Join(root, "old-home")
	for _, dir := range []string{filepath.Join(gone, "city", "a"), filepath.Join(gone, "city", "b"), filepath.Join(gone, "x")} {
		if rel, err := probe.relation(dir); err != nil || rel != folderApart {
			t.Fatalf("relation(%s) = %v, %v, want apart", dir, rel, err)
		}
	}
	if len(probe.missing) != 1 || probe.missing[0] != gone {
		t.Fatalf("missing = %q, want only %q", probe.missing, gone)
	}
	for dir, want := range map[string]folderRelation{
		target:                                  folderIs,
		filepath.Join(target, "missing", "sub"): folderApart,
		root:                                    folderApart,
	} {
		if rel, err := probe.relation(dir); err != nil || rel != want {
			t.Fatalf("relation(%s) = %v, %v, want %v", dir, rel, err, want)
		}
	}
	inside := filepath.Join(target, "sub")
	if err := os.Mkdir(inside, 0o755); err != nil {
		t.Fatalf("mkdir sub: %v", err)
	}
	if rel, err := probe.relation(inside); err != nil || rel != folderInside {
		t.Fatalf("relation(%s) = %v, %v, want inside", inside, rel, err)
	}
}

// TestRecordedFolderProbeFailsWhenAComparedFolderCannotBeRead pins that a read
// that fails while the probe walks a recorded folder's resolved path is an
// error, which keeps the folder (sessionRecordsBlockPrune), and not an answer
// that the two folders are apart. Here the read of the probe's own folder fails
// as the walk reaches it from a folder inside it, after that folder's links
// resolved. A folder the walk finds gone is no error: it lies apart, as a
// recorded folder that does not exist does.
func TestRecordedFolderProbeFailsWhenAComparedFolderCannotBeRead(t *testing.T) {
	root := t.TempDir()
	target := filepath.Join(root, "target")
	inside := filepath.Join(target, "sub")
	beside := filepath.Join(root, "beside")
	for _, dir := range []string{inside, beside} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatalf("mkdir %s: %v", dir, err)
		}
	}
	probeFailingAt := func(dir string, readErr error) *recordedFolderProbe {
		t.Helper()
		probe, err := newRecordedFolderProbe(target)
		if err != nil {
			t.Fatalf("newRecordedFolderProbe: %v", err)
		}
		resolved, err := filepath.EvalSymlinks(dir)
		if err != nil {
			t.Fatalf("resolve %s: %v", dir, err)
		}
		probe.stat = func(path string) (os.FileInfo, error) {
			if path == resolved {
				return nil, &os.PathError{Op: "stat", Path: path, Err: readErr}
			}
			return os.Stat(path)
		}
		return probe
	}

	readErr := errors.New("input/output error")
	if rel, err := probeFailingAt(target, readErr).relation(inside); !errors.Is(err, readErr) {
		t.Fatalf("relation(%s) with the read of %s failing = %v, %v, want the read's error", inside, target, rel, err)
	}
	if rel, err := probeFailingAt(beside, os.ErrNotExist).relation(beside); err != nil || rel != folderApart {
		t.Fatalf("relation(%s) with it gone during the walk = %v, %v, want apart", beside, rel, err)
	}
}

// TestWriteWorktreeStaleMarker_HeaderIsMachineReadable pins the marker's
// machine-readable header itself (ga-owvytd: "Emit the full header set ...
// blocking=no is right for all three of these", then a blank line and the
// prose). assertWorktreeStaleMarker only looks for "blocking=no" anywhere in
// the file, and every guidance branch also says "(blocking=no)" in its prose,
// so a header that said blocking=yes, or had no blocking= line at all, would
// still satisfy it. This test reads the header block alone: the lines before
// the first blank line, split into key=value fields.
func TestWriteWorktreeStaleMarker_HeaderIsMachineReadable(t *testing.T) {
	for _, reason := range []string{
		worktreeStaleReasonUncommittedWork,
		worktreeStaleReasonUnpushedCommits,
	} {
		t.Run(reason, func(t *testing.T) {
			dir := t.TempDir()
			var stderr bytes.Buffer
			writeWorktreeStaleMarker(&fakeGitProbe{isRepo: true, currentBranch: "builder/ga-abc123"}, dir, reason, &stderr)
			data, err := os.ReadFile(filepath.Join(dir, worktreeStaleFileName))
			if err != nil {
				t.Fatalf("reading marker: %v", err)
			}
			header, prose, found := strings.Cut(string(data), "\n\n")
			if !found {
				t.Fatalf("marker = %q, want a blank line between the header and the prose", data)
			}
			if !strings.HasPrefix(prose, "WHAT HAPPENED\n") {
				t.Errorf("text after the header = %q, want it to start with WHAT HAPPENED", prose)
			}
			fields := map[string]string{}
			for _, line := range strings.Split(header, "\n") {
				key, value, ok := strings.Cut(line, "=")
				if !ok {
					t.Fatalf("header line %q is not key=value (header = %q)", line, header)
				}
				fields[key] = value
			}
			for key, want := range map[string]string{
				"branch":     "builder/ga-abc123",
				"worktree":   dir,
				"reason":     reason,
				"blocking":   "no",
				"written-by": "session-reconciler",
			} {
				if got := fields[key]; got != want {
					t.Errorf("header %s = %q, want %q (header = %q)", key, got, want, header)
				}
			}
			if _, err := time.Parse(time.RFC3339, fields["at"]); err != nil {
				t.Errorf("header at = %q is not RFC3339: %v", fields["at"], err)
			}
		})
	}
}
