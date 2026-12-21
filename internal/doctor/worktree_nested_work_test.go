package doctor

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/testutil"
)

// nestedWorkCases lists no work, then every shape of work testutil plants,
// for a test that checks a removal keeps a tree holding each and removes a
// tree holding none.
func nestedWorkCases() []testutil.NestedWork {
	return append([]testutil.NestedWork{""}, testutil.AllNestedWork...)
}

// nestedWorkName names a nestedWorkCases entry as a subtest.
func nestedWorkName(work testutil.NestedWork) string {
	if work == "" {
		return "nothing beneath it"
	}
	return string(work)
}

// pushedRigWithExclude returns a repository with one commit pushed to a bare
// origin, whose worktrees all ignore the folders patterns name, through its
// info/exclude.
func pushedRigWithExclude(t *testing.T, patterns ...string) string {
	t.Helper()
	rig, _ := testutil.InitGitRepo(t)
	origin := filepath.Join(t.TempDir(), "origin.git")
	testutil.RunGit(t, rig, "init", "--quiet", "--bare", origin)
	testutil.RunGit(t, rig, "remote", "add", "origin", origin)
	testutil.RunGit(t, rig, "push", "--quiet", "origin", "HEAD")
	info := filepath.Join(rig, ".git", "info")
	if err := os.MkdirAll(info, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", info, err)
	}
	if err := os.WriteFile(filepath.Join(info, "exclude"), []byte(strings.Join(patterns, "\n")+"\n"), 0o644); err != nil {
		t.Fatalf("write info/exclude: %v", err)
	}
	return rig
}

// TestNestedWorktreePruneCheck_KeepsACandidateHoldingNestedWork runs the check
// over a real agent home holding a clean, pushed nested worktree whose ignored
// nested/ folder holds work no other repository has. The candidate's own
// status reads clean, and Fix removes it with --force, so only the walk
// beneath it sees that work: Run lists the candidate as not prunable, with a
// reason that names the path keeping it, and Fix leaves it and the work in
// place. With nothing beneath it, Fix removes the candidate.
func TestNestedWorktreePruneCheck_KeepsACandidateHoldingNestedWork(t *testing.T) {
	for _, work := range nestedWorkCases() {
		t.Run(nestedWorkName(work), func(t *testing.T) {
			city := t.TempDir()
			rig := pushedRigWithExclude(t, "worktrees/", "nested/")
			home := filepath.Join(city, ".gc", "worktrees", "rig-a", "polecat-1")
			testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", home)
			candidate := filepath.Join(home, "worktrees", "task")
			testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", candidate)
			nested := filepath.Join(candidate, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
				if status := testutil.RunGit(t, candidate, "status", "--porcelain"); status != "" {
					t.Fatalf("precondition: the candidate's own status = %q, want clean", status)
				}
			}
			c := NewNestedWorktreePruneCheck(config.DoctorConfig{}, noLiveWorktrees)
			ctx := &CheckContext{CityPath: city}

			r := c.Run(ctx)
			if len(c.findings) != 1 {
				t.Fatalf("findings = %+v, want the one nested worktree; details=%v", c.findings, r.Details)
			}
			if work == "" {
				if !c.findings[0].safeToRm {
					t.Fatalf("finding = %+v, want it safe to remove", c.findings[0])
				}
				if err := c.Fix(ctx); err != nil {
					t.Fatalf("Fix: %v", err)
				}
				if _, err := os.Stat(candidate); !os.IsNotExist(err) {
					t.Fatalf("Fix left the clean candidate %s: %v", candidate, err)
				}
				return
			}
			if c.findings[0].safeToRm || !strings.Contains(c.findings[0].reason, nested) {
				t.Fatalf("finding = %+v, want it kept with a reason naming %s", c.findings[0], nested)
			}
			if c.findings[0].probeErr || r.Status != StatusOK {
				t.Fatalf("status = %d, finding = %+v, want work found beneath the candidate, not an inspection failure", r.Status, c.findings[0])
			}
			if !strings.Contains(strings.Join(r.Details, "\n"), nested) {
				t.Fatalf("details = %v, want them to name %s", r.Details, nested)
			}
			if err := c.Fix(ctx); err != nil {
				t.Fatalf("Fix: %v", err)
			}
			if _, err := os.Stat(candidate); err != nil {
				t.Fatalf("Fix removed the candidate holding %s: %v", work, err)
			}
			intact(t)
		})
	}
}

// plantUnreadableCheckout makes path a linked worktree of a new repository
// whose index git cannot read, so nothing can tell whether it holds work.
func plantUnreadableCheckout(t *testing.T, path string) {
	t.Helper()
	other, _ := testutil.InitGitRepo(t)
	testutil.RunGit(t, other, "worktree", "add", "--quiet", "--detach", path)
	index := filepath.Join(testutil.RunGit(t, path, "rev-parse", "--absolute-git-dir"), "index")
	if err := os.WriteFile(index, []byte("not an index"), 0o644); err != nil {
		t.Fatalf("writing %s: %v", index, err)
	}
}

// TestNestedWorktreePruneCheck_ReportsAnUnreadableWalkAsAnInspectionFailure
// runs the check over a candidate whose ignored nested/ folder holds a
// checkout git cannot read. The walk beneath the candidate cannot tell whether
// that checkout holds work, so Run keeps the candidate as an inspection
// failure and warns, where work the walk finds leaves the check OK.
func TestNestedWorktreePruneCheck_ReportsAnUnreadableWalkAsAnInspectionFailure(t *testing.T) {
	city := t.TempDir()
	rig := pushedRigWithExclude(t, "worktrees/", "nested/")
	home := filepath.Join(city, ".gc", "worktrees", "rig-a", "polecat-1")
	testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", home)
	candidate := filepath.Join(home, "worktrees", "task")
	testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", candidate)
	nested := filepath.Join(candidate, "nested", "keep")
	plantUnreadableCheckout(t, nested)

	c := NewNestedWorktreePruneCheck(config.DoctorConfig{}, noLiveWorktrees)
	r := c.Run(&CheckContext{CityPath: city})
	if len(c.findings) != 1 || c.findings[0].safeToRm || !c.findings[0].probeErr {
		t.Fatalf("findings = %+v, want the candidate kept as an inspection failure", c.findings)
	}
	if r.Status != StatusWarning || !strings.Contains(r.Message, "1 inspection failure") {
		t.Fatalf("status = %d, message = %q, want a warning that counts the inspection failure", r.Status, r.Message)
	}
	if !strings.Contains(strings.Join(r.Details, "\n"), nested) {
		t.Fatalf("details = %v, want them to name %s", r.Details, nested)
	}
}

// TestNestedWorktreePruneCheck_FixRechecksNestedWork pins Fix's revalidation:
// work that comes to sit beneath a candidate after Run found it safe keeps the
// candidate, and Fix says why.
func TestNestedWorktreePruneCheck_FixRechecksNestedWork(t *testing.T) {
	city := t.TempDir()
	rig := pushedRigWithExclude(t, "worktrees/", "nested/")
	home := filepath.Join(city, ".gc", "worktrees", "rig-a", "polecat-1")
	testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", home)
	candidate := filepath.Join(home, "worktrees", "task")
	testutil.RunGit(t, rig, "worktree", "add", "--quiet", "--detach", candidate)
	c := NewNestedWorktreePruneCheck(config.DoctorConfig{}, noLiveWorktrees)
	ctx := &CheckContext{CityPath: city}
	c.Run(ctx)
	if len(c.findings) != 1 || !c.findings[0].safeToRm {
		t.Fatalf("findings = %+v, want the clean candidate safe to remove", c.findings)
	}

	nested := filepath.Join(candidate, "nested", "keep")
	intact := testutil.PlantNestedWork(t, nested, testutil.BareCloneWithUniqueCommit)
	err := c.Fix(ctx)
	if err == nil || !strings.Contains(err.Error(), nested) {
		t.Fatalf("Fix = %v, want an error naming %s", err, nested)
	}
	intact(t)
}

// brokenWorktreeAt makes path a worktree of a new repository, then deletes its
// private git directory, which leaves the .git file naming a directory that no
// longer exists: the worktree WorktreeCheck reports as broken.
func brokenWorktreeAt(t *testing.T, path string) {
	t.Helper()
	repo, _ := testutil.InitGitRepo(t)
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(path), err)
	}
	testutil.RunGit(t, repo, "worktree", "add", "--quiet", "--detach", path)
	gitDir := testutil.RunGit(t, path, "rev-parse", "--absolute-git-dir")
	if err := os.RemoveAll(gitDir); err != nil {
		t.Fatalf("removing %s: %v", gitDir, err)
	}
}

// TestWorktreeCheck_KeepsABrokenWorktreeHoldingNestedWork runs the check over
// a real worktree whose git directory is gone and whose nested/ folder holds
// work no other repository has. Fix deletes a broken worktree's whole folder,
// so Run lists the worktree as kept, with a reason that names the path keeping
// it, and Fix leaves it and the work in place. With nothing beneath it, Fix
// removes the broken worktree.
func TestWorktreeCheck_KeepsABrokenWorktreeHoldingNestedWork(t *testing.T) {
	for _, work := range nestedWorkCases() {
		t.Run(nestedWorkName(work), func(t *testing.T) {
			city := setupCity(t, "[workspace]\nname = \"test\"\n")
			wt := filepath.Join(city, ".gc", "worktrees", "myrig", "agent1")
			brokenWorktreeAt(t, wt)
			nested := filepath.Join(wt, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
			}
			c := &WorktreeCheck{}
			ctx := &CheckContext{CityPath: city}

			r := c.Run(ctx)
			if r.Status != StatusError {
				t.Fatalf("status = %d, want Error for a broken worktree; msg=%s", r.Status, r.Message)
			}
			if err := c.Fix(ctx); err != nil {
				t.Fatalf("Fix: %v", err)
			}
			if work == "" {
				if _, err := os.Stat(wt); !os.IsNotExist(err) {
					t.Fatalf("Fix left the broken worktree %s: %v", wt, err)
				}
				return
			}
			if !strings.Contains(strings.Join(r.Details, "\n"), nested) {
				t.Fatalf("details = %v, want them to name %s", r.Details, nested)
			}
			if _, err := os.Stat(wt); err != nil {
				t.Fatalf("Fix removed the broken worktree holding %s: %v", work, err)
			}
			intact(t)
		})
	}
}

// TestWorktreeCheck_CountsAnUnreadableWorktreeApart runs the check over a
// broken worktree holding work beneath it and one holding a checkout git
// cannot read. Run keeps both, and its message counts the one kept for work
// apart from the one it cannot read whole.
func TestWorktreeCheck_CountsAnUnreadableWorktreeApart(t *testing.T) {
	city := setupCity(t, "[workspace]\nname = \"test\"\n")
	withWork := filepath.Join(city, ".gc", "worktrees", "myrig", "agent1")
	brokenWorktreeAt(t, withWork)
	testutil.PlantNestedWork(t, filepath.Join(withWork, "nested", "keep"), testutil.AllNestedWork[0])
	unread := filepath.Join(city, ".gc", "worktrees", "myrig", "agent2")
	brokenWorktreeAt(t, unread)
	plantUnreadableCheckout(t, filepath.Join(unread, "nested", "keep"))

	r := (&WorktreeCheck{}).Run(&CheckContext{CityPath: city})
	if r.Status != StatusError {
		t.Fatalf("status = %d, want Error for broken worktrees; msg=%s", r.Status, r.Message)
	}
	if want := "1 kept due to work beneath them, 1 because the check cannot read them whole"; !strings.Contains(r.Message, want) {
		t.Fatalf("message = %q, want it to say %q", r.Message, want)
	}
}

// TestWorktreeCheck_FixRechecksBeforeEachRemoval pins Fix's revalidation: a
// worktree Run found broken and empty keeps its folder when work comes to sit
// beneath it before Fix, and Fix says why while it still removes the other
// broken worktree.
func TestWorktreeCheck_FixRechecksBeforeEachRemoval(t *testing.T) {
	city := setupCity(t, "[workspace]\nname = \"test\"\n")
	kept := filepath.Join(city, ".gc", "worktrees", "myrig", "agent1")
	gone := filepath.Join(city, ".gc", "worktrees", "myrig", "agent2")
	brokenWorktreeAt(t, kept)
	brokenWorktreeAt(t, gone)
	c := &WorktreeCheck{}
	ctx := &CheckContext{CityPath: city}
	if r := c.Run(ctx); len(r.Details) != 2 {
		t.Fatalf("details = %v, want both broken worktrees", r.Details)
	}

	nested := filepath.Join(kept, "nested", "keep")
	intact := testutil.PlantNestedWork(t, nested, testutil.DirtyWorktreeOfAnotherRepository)
	err := c.Fix(ctx)
	if err == nil || !strings.Contains(err.Error(), nested) {
		t.Fatalf("Fix = %v, want an error naming %s", err, nested)
	}
	intact(t)
	if _, err := os.Stat(gone); !os.IsNotExist(err) {
		t.Fatalf("Fix left the other broken worktree %s: %v", gone, err)
	}
}

// TestWorktreeCheck_FixLeavesAWorktreeValidAgain pins Fix's other recheck: a
// real worktree whose git directory was moved away when Run found it broken,
// and is back where its .git file points by the time Fix runs, is valid
// again, so Fix leaves it and the uncommitted file in it in place.
func TestWorktreeCheck_FixLeavesAWorktreeValidAgain(t *testing.T) {
	city := setupCity(t, "[workspace]\nname = \"test\"\n")
	wt := filepath.Join(city, ".gc", "worktrees", "myrig", "agent1")
	repo, _ := testutil.InitGitRepo(t)
	if err := os.MkdirAll(filepath.Dir(wt), 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", filepath.Dir(wt), err)
	}
	testutil.RunGit(t, repo, "worktree", "add", "--quiet", "--detach", wt)
	draft := filepath.Join(wt, "draft.txt")
	if err := os.WriteFile(draft, []byte("unsaved\n"), 0o644); err != nil {
		t.Fatalf("writing %s: %v", draft, err)
	}
	gitDir := testutil.RunGit(t, wt, "rev-parse", "--absolute-git-dir")
	away := gitDir + ".away"
	if err := os.Rename(gitDir, away); err != nil {
		t.Fatalf("moving %s away: %v", gitDir, err)
	}
	c := &WorktreeCheck{}
	ctx := &CheckContext{CityPath: city}
	if r := c.Run(ctx); r.Status != StatusError || len(r.Details) != 1 {
		t.Fatalf("Run = status %d, details %v; want the one broken worktree", r.Status, r.Details)
	}

	if err := os.Rename(away, gitDir); err != nil {
		t.Fatalf("moving %s back: %v", gitDir, err)
	}
	if err := c.Fix(ctx); err != nil {
		t.Fatalf("Fix: %v", err)
	}
	if data, err := os.ReadFile(draft); err != nil || string(data) != "unsaved\n" {
		t.Fatalf("Fix removed the worktree that is valid again: %s = %q, %v", draft, data, err)
	}
}
