package main

import (
	"context"
	"errors"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/pathutil"
	"github.com/gastownhall/gascity/internal/rollout/gate"
	"github.com/gastownhall/gascity/internal/runtime"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
)

// closedWorkerDirCity is a city whose controller folds a bead event feed into
// session list transitions (sessionListFeed), over a rig with real git
// worktrees (cliPruneCity), and runs each closed session's worker_dir reclaim
// synchronously in place of closedWorkerDirDispatch's goroutine.
type closedWorkerDirCity struct {
	*cliPruneCity
	feed *sessionListFeed
	cfg  *config.City
}

func newClosedWorkerDirCity(t *testing.T) *closedWorkerDirCity {
	t.Helper()
	return newClosedWorkerDirCityOver(t, func(*cliPruneCity) *sessionListFeed {
		return newSessionListFeedOver(t, sessionListTestBacking(t))
	})
}

// newAtomicClosedWorkerDirCity is newClosedWorkerDirCity over a backing with
// the atomic terminal close the v2 close's row writer requires. Its feed has
// no MemStore backing to close in as another process.
func newAtomicClosedWorkerDirCity(t *testing.T) *closedWorkerDirCity {
	t.Helper()
	return newClosedWorkerDirCityOver(t, func(*cliPruneCity) *sessionListFeed {
		return cachedSessionListFeed(t, beads.NewAtomicCloseMemStore())
	})
}

// newClosedWorkerDirCityOnItsStore is newClosedWorkerDirCity whose controller
// caches the city's own store, the one a gc command run as a process of its
// own writes, opened as newControllerState opens it: long-lived, so the
// controller's class handles view it as they view the controller's own. Its
// feed has no MemStore backing.
func newClosedWorkerDirCityOnItsStore(t *testing.T) *closedWorkerDirCity {
	t.Helper()
	return newClosedWorkerDirCityOver(t, func(c *cliPruneCity) *sessionListFeed {
		opened, err := newControllerStateOpenCityStore(c.cityDir, gate.ModeUnset, beads.NativeTransportOff)
		if err != nil {
			t.Fatalf("open the city's store as the controller does: %v", err)
		}
		return cachedSessionListFeed(t, opened.Store)
	})
}

// cachedSessionListFeed is a feed whose controller caches backing.
func cachedSessionListFeed(t *testing.T, backing beads.Store) *sessionListFeed {
	t.Helper()
	countBeadCloseAutocloseDispatches(t)
	ep := events.NewFake()
	cache := beads.NewCachingStore(backing, cacheChangeRecorder(ep))
	if err := cache.Prime(context.Background()); err != nil {
		t.Fatalf("Prime: %v", err)
	}
	cs := &controllerState{cityBeadStore: cache, eventProv: ep, pokeCh: make(chan struct{}, 1)}
	return &sessionListFeed{t: t, cs: cs, ep: ep, cache: cache}
}

// newClosedWorkerDirCityOver is a closedWorkerDirCity whose feed feedOver
// builds, given the city.
func newClosedWorkerDirCityOver(t *testing.T, feedOver func(c *cliPruneCity) *sessionListFeed) *closedWorkerDirCity {
	t.Helper()
	c := newCLIPruneCity(t)
	feed := feedOver(c)
	cfg, err := loadCityConfig(c.cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	feed.cs.cityPath = c.cityDir
	feed.cs.cfg = cfg
	orig := closedWorkerDirDispatch
	closedWorkerDirDispatch = func(fn func()) { fn() }
	t.Cleanup(func() { closedWorkerDirDispatch = orig })
	return &closedWorkerDirCity{cliPruneCity: c, feed: feed, cfg: cfg}
}

// helperPrunes sets the helper agent's prune_worker_dir.
func (c *closedWorkerDirCity) helperPrunes(prune *bool) {
	c.t.Helper()
	for i := range c.cfg.Agents {
		if c.cfg.Agents[i].Name == "helper" {
			c.cfg.Agents[i].PruneWorkerDir = prune
			return
		}
	}
	c.t.Fatal("the city has no helper agent")
}

// open creates an open helper session, helper-1, working in a fresh worktree
// of the rig, through the controller's session handle over its cache, and
// delivers its events.
func (c *closedWorkerDirCity) open(meta map[string]string) (beads.Bead, string) {
	c.t.Helper()
	dir := c.worktree(filepath.Join(c.helperWT, "helper-1"))
	b := c.sessionIn(c.feed.cs.Stores().Sessions().Store, "helper-1", dir, meta)
	c.feed.deliver()
	return b, dir
}

// info is the controller's projection of the session row id.
func (c *closedWorkerDirCity) info(id string) sessionpkg.Info {
	c.t.Helper()
	info, err := sessionpkg.NewStore(beads.SessionStore{Store: c.feed.cache}).Get(id)
	if err != nil {
		c.t.Fatalf("Get(%s): %v", id, err)
	}
	return info
}

// closeAsAnotherProcess closes id in the backing, as a command run as its own
// process does, and records the bead event its writer emits.
func (c *closedWorkerDirCity) closeAsAnotherProcess(eventType, actor, id string) {
	c.t.Helper()
	if err := c.feed.backing.Close(id); err != nil {
		c.t.Fatalf("close %s in the backing: %v", id, err)
	}
	row, err := c.feed.backing.Get(id)
	if err != nil {
		c.t.Fatalf("Get(%s): %v", id, err)
	}
	c.feed.record(eventType, actor, row)
}

var poolSession = map[string]string{"pool_managed": "true", "session_origin": ""}

// namedPoolSession is a configured named session whose row still carries a
// pool marker, as a seat the named session took over does until the sync
// clears it.
var namedPoolSession = map[string]string{"pool_managed": "true", "session_origin": "named", sessionpkg.NamedSessionMetadataKey: "true"}

// TestSessionCloseRemovesTheWorkerDirItsAgentAsksFor pins the controller's
// one worker_dir step on a session close its bead event watcher sees: with
// nothing set, an unnamed pool seat's folder goes, and a hand-started
// session's and a configured named session's stay, pool marker or not; an
// agent's prune_worker_dir decides either way; and auto_prune_worker_dir =
// false keeps every folder.
func TestSessionCloseRemovesTheWorkerDirItsAgentAsksFor(t *testing.T) {
	yes, no := true, false
	for _, tc := range []struct {
		name    string
		meta    map[string]string
		agent   *bool
		cityOff bool
		stays   bool
	}{
		{name: "a pool session of an agent that sets nothing", meta: poolSession},
		{name: "a hand-started session of an agent that sets nothing", stays: true},
		{name: "a hand-started session of an agent that prunes", agent: &yes},
		{name: "a pool session of an agent that keeps", meta: poolSession, agent: &no, stays: true},
		{name: "a configured named session with a pool marker, of an agent that sets nothing", meta: namedPoolSession, stays: true},
		{name: "a configured named session with a pool marker, of an agent that prunes", meta: namedPoolSession, agent: &yes},
		{name: "an agent that prunes in a city that keeps every folder", agent: &yes, cityOff: true, stays: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newClosedWorkerDirCity(t)
			c.helperPrunes(tc.agent)
			if tc.cityOff {
				c.cfg.Daemon.AutoPruneWorkerDir = &no
			}
			b, dir := c.open(tc.meta)
			if err := c.feed.cache.Close(b.ID); err != nil {
				t.Fatalf("Close: %v", err)
			}
			c.feed.deliver()
			assertFolder(t, dir, tc.stays, "")
		})
	}
}

// TestEveryWritersSessionCloseReachesTheWorkerDirStep pins that the step acts
// on a close whichever writer made it, since each reaches the watcher as a
// bead event. Two cases stand in for a close another process makes: each
// closes the row behind the controller's cache and records the event that
// process's writer emits, a command's bead.closed or a bd hook's closing
// bead.updated. The others make the close through the controller's own
// store: the API's (Manager.Close, which handleSessionClose reaches through
// its worker handle), a v2 close's, a legacy close's and the rollback of a
// session that never started. TestGCSessionCloseRunAsItsOwnProcessReachesTheWorkerDirStep
// runs gc session close as a process of its own.
func TestEveryWritersSessionCloseReachesTheWorkerDirStep(t *testing.T) {
	yes := true
	now := time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)
	for _, tc := range []struct {
		name   string
		atomic bool // the store has the v2 close's atomic terminal close
		close  func(t *testing.T, c *closedWorkerDirCity, id string)
	}{
		{"another process's close, with the bead.closed its writer emits", false, func(_ *testing.T, c *closedWorkerDirCity, id string) {
			c.closeAsAnotherProcess(events.BeadClosed, "gc", id)
		}},
		{"another process's close, with a bd hook's closing bead.updated", false, func(_ *testing.T, c *closedWorkerDirCity, id string) {
			c.closeAsAnotherProcess(events.BeadUpdated, "bd", id)
		}},
		{"the API's close", false, func(t *testing.T, c *closedWorkerDirCity, id string) {
			mgr := sessionpkg.NewManagerWithOptions(beads.SessionStore{Store: c.feed.cache}, runtime.NewFake(), sessionpkg.WithCityPath(c.cityDir))
			if err := mgr.Close(context.Background(), testOperatorIn(t, c.cityDir), id); err != nil {
				t.Fatalf("Manager.Close: %v", err)
			}
		}},
		{"a v2 close", true, func(t *testing.T, c *closedWorkerDirCity, id string) {
			// The v2 close's row writer (fencedWriter.closeRow) closes through
			// a store whose reads of the row go to the backing.
			fresh := freshRowStore{blindWriteRefusingStore: blindWriteRefusingStore{inner: c.feed.cache}, cache: c.feed.cache}
			closed, err := sessionFrontDoor(fresh).CloseWithMetadataIfMatch(id, func(sessionpkg.Info, sessionpkg.PersistedResponse) (sessionpkg.MetadataPatch, bool) {
				return sessionpkg.MetadataPatch{"close_reason": "drained"}, true
			})
			if err != nil || !closed {
				t.Fatalf("CloseWithMetadataIfMatch = %v, %v; want the row closed", closed, err)
			}
		}},
		{"a legacy close", false, func(t *testing.T, c *closedWorkerDirCity, id string) {
			if !closeSeat(c.feed.cache, nil, c.info(id), closeWhy{reason: "orphaned", gate: closeReleasing}, now, io.Discard) {
				t.Fatal("closeSeat did not close the row")
			}
		}},
		{"the rollback of a session that never started", false, func(t *testing.T, c *closedWorkerDirCity, id string) {
			if !closeSeat(c.feed.cache, nil, c.info(id), closeWhy{reason: string(sessionpkg.StateFailedCreate), gate: closeRollback}, now, io.Discard) {
				t.Fatal("closeSeat did not roll the row back")
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			newCity := newClosedWorkerDirCity
			if tc.atomic {
				newCity = newAtomicClosedWorkerDirCity
			}
			c := newCity(t)
			c.helperPrunes(&yes)
			b, dir := c.open(nil)
			tc.close(t, c, b.ID)
			c.feed.deliver()
			if !c.info(b.ID).Closed {
				t.Fatal("the row is still open; the scenario is vacuous")
			}
			assertFolder(t, dir, false, "")
		})
	}
}

// TestGCSessionCloseRunAsItsOwnProcessReachesTheWorkerDirStep runs gc session
// close as a process of its own against the city's store, and pins that the
// close reaches the step once the controller takes in the row that process
// wrote, as it takes in any write it did not make (CachingStore.RefreshRow):
// the folder goes.
func TestGCSessionCloseRunAsItsOwnProcessReachesTheWorkerDirStep(t *testing.T) {
	yes := true
	c := newClosedWorkerDirCityOnItsStore(t)
	c.helperPrunes(&yes)
	b, dir := c.open(nil)
	out := runCommandIn(t, c.cityDir, reexecGCTestBinaryForTests(t), "session", "close", b.ID)
	if _, err := c.feed.cache.RefreshRow(b.ID); err != nil {
		t.Fatalf("RefreshRow(%s): %v", b.ID, err)
	}
	c.feed.deliver()
	if !c.info(b.ID).Closed {
		t.Fatalf("the row is still open after gc session close; the scenario is vacuous: %s", out)
	}
	assertFolder(t, dir, false, out)
}

// TestSessionCloseRunsTheWorkerDirStepOffTheWatcher pins that the watcher
// hands a close to closedWorkerDirDispatch rather than removing the folder on
// its own goroutine, and that the handed-off reclaim removes it.
func TestSessionCloseRunsTheWorkerDirStepOffTheWatcher(t *testing.T) {
	c := newClosedWorkerDirCity(t)
	var handed []func()
	closedWorkerDirDispatch = func(fn func()) { handed = append(handed, fn) }
	b, dir := c.open(poolSession)
	if err := c.feed.cache.Close(b.ID); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c.feed.deliver()
	if len(handed) != 1 {
		t.Fatalf("the watcher handed %d reclaims to the dispatch, want 1", len(handed))
	}
	assertFolder(t, dir, true, "")
	handed[0]()
	assertFolder(t, dir, false, "")
}

// TestSessionCloseKeepsAFolderASessionOpenedSinceRecords pins the step's late
// read: a session of another name that opens in the folder after the reclaim
// listed the open sessions, while it probes the folder, keeps it.
func TestSessionCloseKeepsAFolderASessionOpenedSinceRecords(t *testing.T) {
	c := newClosedWorkerDirCity(t)
	b, dir := c.open(poolSession)
	orig := pruneWorktree
	t.Cleanup(func() { pruneWorktree = orig })
	probed := 0
	pruneWorktree = func(info sessionpkg.Info, cityPath string, cfg *config.City, liveness worktreeLivenessInputs, stderr io.Writer) {
		probed++
		c.sessionIn(c.feed.cache, "helper-2", dir, maps.Clone(poolSession))
		orig(info, cityPath, cfg, liveness, stderr)
	}
	if err := c.feed.cache.Close(b.ID); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c.feed.deliver()
	if probed != 1 {
		t.Fatalf("prunes = %d, want 1", probed)
	}
	assertFolder(t, dir, true, "")
}

// removalHookProbe is a gitProbe whose WorktreeRemove runs before first, when
// set.
type removalHookProbe struct {
	gitProbe
	before func()
}

func (p removalHookProbe) WorktreeRemove(path string, force bool) error {
	if p.before != nil {
		p.before()
	}
	return p.gitProbe.WorktreeRemove(path, force)
}

// TestSessionCloseHoldsTheSlotsNextSessionUntilTheFolderIsGone pins the step's
// hold on the closed session's names for the slot's next session, as the pool
// creator makes it: a fresh session name, the slot's identity as its agent
// name, which the closed row records too, and the locks
// poolSessionCreateLockIdentifiers names. Created after the step's last list
// of the open sessions, just before the removal, it waits on the identity's
// lock until the folder is gone, and starts in a fresh one, where the draft it
// writes stays.
func TestSessionCloseHoldsTheSlotsNextSessionUntilTheFolderIsGone(t *testing.T) {
	c := newClosedWorkerDirCity(t)
	const template, slot = "demo/helper", "demo/helper-1"
	identifiers, err := derivePoolSessionIdentifiers(c.cfg, template, poolSessionCreateIdentity{AgentName: slot, Slot: 1, TransientSlot: true}, "")
	if err != nil {
		t.Fatalf("derivePoolSessionIdentifiers: %v", err)
	}
	lockIDs := poolSessionCreateLockIdentifiers(identifiers, slot, "")
	slotSession := func(beadID string) map[string]string {
		meta := maps.Clone(poolSession)
		meta["agent_name"] = slot
		meta["session_name"] = PoolSessionName(template, beadID)
		return meta
	}
	b, dir := c.open(slotSession("gc-prev"))
	draft := filepath.Join(dir, "draft.txt")
	startNext := func() error {
		next := slotSession("gc-next")
		c.sessionIn(c.feed.cache, next["session_name"], dir, next)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return err
		}
		return os.WriteFile(draft, []byte("unsaved\n"), 0o644)
	}
	removing, waited := false, false
	orig := newGitProbe
	t.Cleanup(func() { newGitProbe = orig })
	newGitProbe = func(path string) gitProbe {
		gp := orig(path)
		if !pathutil.SamePath(path, c.rigRoot) {
			return gp
		}
		return removalHookProbe{gitProbe: gp, before: func() {
			removing = true
			for _, id := range lockIDs {
				held, err := citySessionIdentifierLockHeld(c.cityDir, id)
				if errors.Is(err, os.ErrNotExist) {
					held, err = false, nil // nothing has made the city's lock directory
				}
				if err != nil {
					t.Fatalf("probing the lock on %s: %v", id, err)
				}
				if held {
					waited = true // the next session's create waits for the step
					return
				}
			}
			if err := startNext(); err != nil {
				t.Fatalf("starting the next session: %v", err)
			}
		}}
	}
	if err := c.feed.cache.Close(b.ID); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c.feed.deliver()
	if !removing {
		t.Fatal("the step never removed the folder; the scenario is vacuous")
	}
	if !waited {
		t.Fatalf("the slot's next session was not held off the removal: the step held none of the locks its creator takes, %q", lockIDs)
	}
	if err := sessionpkg.WithCitySessionIdentifierLocks(c.cityDir, lockIDs, startNext); err != nil {
		t.Fatalf("starting the next session: %v", err)
	}
	if _, err := os.Stat(draft); err != nil {
		t.Fatalf("the next session's draft is gone: %v", err)
	}
}

// TestSessionCloseReadsTheOpenSessionsFromTheStore pins that the step lists
// the open sessions from the store, not from the controller's cache: a session
// another process opened in the folder, whose event the controller has not
// applied yet, keeps it.
func TestSessionCloseReadsTheOpenSessionsFromTheStore(t *testing.T) {
	c := newClosedWorkerDirCity(t)
	b, dir := c.open(poolSession)
	c.sessionIn(c.feed.backing, "helper-2", dir, maps.Clone(poolSession))
	if err := c.feed.cache.Close(b.ID); err != nil {
		t.Fatalf("Close: %v", err)
	}
	c.feed.deliver()
	assertFolder(t, dir, true, "")
}

// TestWorktreeRereadBlocksPrune pins the prune's last gate, the late read of
// the open sessions just before the removal: another open session the late
// read lists in the folder keeps it, and so does a late read that fails, while
// a late read that lists only the closing session's own directory, or none,
// removes the folder where it is.
func TestWorktreeRereadBlocksPrune(t *testing.T) {
	for _, tc := range []struct {
		name      string
		reread    func(workerDir string) ([]sessionWorkDir, error)
		wantPrune bool
	}{
		{name: "no late read", wantPrune: true},
		{name: "another session records the folder", reread: func(dir string) ([]sessionWorkDir, error) {
			return []sessionWorkDir{{sessionID: "session-2", dir: dir}}, nil
		}},
		{name: "another session records a directory beneath it", reread: func(dir string) ([]sessionWorkDir, error) {
			return []sessionWorkDir{{sessionID: "session-2", dir: filepath.Join(dir, "sub")}}, nil
		}},
		{name: "the late read fails", reread: func(string) ([]sessionWorkDir, error) {
			return nil, io.ErrUnexpectedEOF
		}},
		{name: "only the closing session records it", wantPrune: true, reread: func(dir string) ([]sessionWorkDir, error) {
			return []sessionWorkDir{{sessionID: "session-1", dir: dir}}, nil
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fx := newPruneFixture(t)
			rigProbe := &fakeGitProbe{isRepo: true}
			fx.setProbe(fx.rigRoot, rigProbe)
			liveness := livePruneAllowed()
			if tc.reread != nil {
				liveness.reread = func() ([]sessionWorkDir, error) { return tc.reread(fx.workerDir) }
			}
			pruneAgentHomeWorktreeIfSafeInfo(fx.sessionInfo(), fx.cityPath, fx.cfg, liveness, io.Discard)
			if rigProbe.removeInvoked != tc.wantPrune || (tc.wantPrune && rigProbe.removedPath != fx.workerDir) {
				t.Fatalf("WorktreeRemove invoked = %v on %q, want %v on %q", rigProbe.removeInvoked, rigProbe.removedPath, tc.wantPrune, fx.workerDir)
			}
			if !tc.wantPrune {
				assertFolder(t, fx.workerDir, true, "")
			}
		})
	}
}

// TestSessionCloseKeepsAWorkerDirThatHoldsWork pins the step's safety rules
// over real git on a hand-started session whose agent prunes: its folder goes
// when it holds nothing to lose, a populated submodule of a pushed commit
// included, and stays when it holds a registered worktree
// with uncommitted changes, a nested checkout whose detached HEAD alone
// reaches a commit, a repository with a commit no other repository has,
// whether a bare clone or a checkout whose git directory sits beside it under
// another name, or when an open session records it as its own work dir.
// An agent that sets nothing keeps a hand-started session's folder.
func TestSessionCloseKeepsAWorkerDirThatHoldsWork(t *testing.T) {
	yes := true
	c := newClosedWorkerDirCity(t)
	dirty := c.worktree(filepath.Join(c.helperWT, "holds-a-change"))
	change := c.worktree(filepath.Join(dirty, "worktrees", "gc-change"))
	if err := os.WriteFile(filepath.Join(change, "draft.txt"), []byte("unsaved\n"), 0o644); err != nil {
		t.Fatalf("write draft: %v", err)
	}
	commitAs := []string{"-c", "user.email=test@test.com", "-c", "user.name=Test"}
	bare := c.worktree(filepath.Join(c.helperWT, "holds-a-bare-clone"))
	saved := filepath.Join(bare, "worktrees", "saved.git")
	runGit(t, c.rigRoot, "clone", "--bare", c.rigRoot, saved)
	tree := strings.TrimSpace(runGit(t, saved, "rev-parse", "HEAD^{tree}"))
	savedCommit := strings.TrimSpace(runGit(t, saved, append(commitAs, "commit-tree", tree, "-p", "HEAD", "-m", "kept only here")...))
	runGit(t, saved, "update-ref", "refs/heads/saved", savedCommit)
	separate := c.worktree(filepath.Join(c.helperWT, "holds-a-git-dir"))
	scratch := filepath.Join(separate, "worktrees", "scratch")
	runGit(t, c.rigRoot, "init", "--separate-git-dir", filepath.Join(separate, "worktrees", "scratch-store"), scratch)
	runGit(t, scratch, append(commitAs, "commit", "--allow-empty", "-m", "kept only here")...)
	scratchCommit := strings.TrimSpace(runGit(t, scratch, "rev-parse", "HEAD"))
	detached := c.worktree(filepath.Join(c.helperWT, "holds-a-detached-commit"))
	review := c.worktree(filepath.Join(detached, "worktrees", "review"))
	runGit(t, review, append(commitAs, "commit", "--allow-empty", "-m", "only its HEAD reaches this")...)
	detachedCommit := strings.TrimSpace(runGit(t, review, "rev-parse", "HEAD"))
	subRepo := filepath.Join(t.TempDir(), "sub")
	runGit(t, c.rigRoot, "init", subRepo)
	runGit(t, subRepo, append(commitAs, "commit", "--allow-empty", "-m", "a submodule")...)
	withSubmodule := c.worktree(filepath.Join(c.helperWT, "holds-a-submodule"))
	runGit(t, withSubmodule, "-c", "protocol.file.allow=always", "submodule", "add", subRepo, "sub")
	runGit(t, withSubmodule, append(commitAs, "commit", "-m", "add a submodule")...)
	runGit(t, withSubmodule, "push", "origin", "HEAD:refs/heads/with-submodule")
	for _, tc := range []struct {
		name   string
		dir    string
		agent  *bool
		shared bool // an open successor session records the same folder
		stays  bool
	}{
		{"an agent that prunes", c.worktree(filepath.Join(c.helperWT, "asks")), &yes, false, false},
		{"an agent that sets nothing", c.worktree(filepath.Join(c.helperWT, "unset")), nil, false, true},
		{"a clean, pushed worktree with a populated submodule", withSubmodule, &yes, false, false},
		{"a dirty nested worktree", dirty, &yes, false, true},
		{"a bare clone holding a commit only it has", bare, &yes, false, true},
		{"a checkout's git directory under another name", separate, &yes, false, true},
		{"a nested checkout whose detached HEAD alone reaches a commit", detached, &yes, false, true},
		{"a folder an open session works in", c.worktree(filepath.Join(c.helperWT, "shared")), &yes, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c.helperPrunes(tc.agent)
			b := c.sessionIn(c.feed.cache, "helper-"+filepath.Base(tc.dir), tc.dir, nil)
			if tc.shared {
				c.sessionIn(c.feed.cache, "helper-"+filepath.Base(tc.dir)+"-successor", tc.dir, nil)
			}
			c.feed.deliver()
			if err := c.feed.cache.Close(b.ID); err != nil {
				t.Fatalf("Close: %v", err)
			}
			c.feed.deliver()
			assertFolder(t, tc.dir, tc.stays, "")
		})
	}
	assertFolder(t, change, true, "")
	runGit(t, saved, "cat-file", "-e", savedCommit+"^{commit}")
	runGit(t, scratch, "cat-file", "-e", scratchCommit+"^{commit}")
	if head := strings.TrimSpace(runGit(t, review, "rev-parse", "HEAD")); head != detachedCommit {
		t.Fatalf("the nested checkout's HEAD = %s, want %s kept", head, detachedCommit)
	}
}

// TestSessionCloseKeepsAFolderTheNextSessionRecordsUnderAnyKey pins that the
// step reads every key an open row records its folder under, as a pool slot's
// next session does when it starts in its predecessor's folder: worker_dir,
// gc.work_dir and the legacy work_dir, with a trailing slash or relative to
// the city.
func TestSessionCloseKeepsAFolderTheNextSessionRecordsUnderAnyKey(t *testing.T) {
	for _, tc := range []struct {
		name     string
		key      string
		slash    bool
		relative bool
	}{
		{name: "worker_dir", key: beadmeta.WorkerDirMetadataKey},
		{name: "gc.work_dir", key: beadmeta.WorkDirMetadataKey},
		{name: "work_dir with a trailing slash", key: beadmeta.LegacyWorkDirMetadataKey, slash: true},
		{name: "work_dir relative to the city", key: beadmeta.LegacyWorkDirMetadataKey, relative: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := newClosedWorkerDirCity(t)
			b, dir := c.open(poolSession)
			recorded := dir
			if tc.slash {
				recorded += "/"
			}
			if tc.relative {
				rel, err := filepath.Rel(c.cityDir, dir)
				if err != nil {
					t.Fatalf("Rel: %v", err)
				}
				recorded = rel
			}
			next := maps.Clone(poolSession)
			next[tc.key] = recorded
			c.sessionIn(c.feed.cache, "helper-2", "", next)
			c.feed.deliver()
			if err := c.feed.cache.Close(b.ID); err != nil {
				t.Fatalf("Close: %v", err)
			}
			c.feed.deliver()
			assertFolder(t, dir, true, "")
		})
	}
}
