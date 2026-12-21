package worktree

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/testutil"
)

// TestCleanupKeepsAWorktreeHoldingNestedWork runs Cleanup over a real,
// merged and clean managed worktree whose ignored nested/ folder holds work
// no other repository has. `git worktree remove` deletes ignored paths even
// without --force, and the worktree's own status reads clean, so only the
// walk beneath it can see that work: Cleanup refuses, names the path that
// keeps the worktree, and leaves the work in place. With nothing beneath it,
// the worktree goes.
func TestCleanupKeepsAWorktreeHoldingNestedWork(t *testing.T) {
	cases := []testutil.NestedWork{""}
	cases = append(cases, testutil.AllNestedWork...)
	for _, work := range cases {
		name := string(work)
		if work == "" {
			name = "nothing beneath it"
		}
		t.Run(name, func(t *testing.T) {
			repo, base := initTestRepo(t)
			excludeNested(t, repo)
			root := t.TempDir()
			wt := filepath.Join(root, "gc-test")
			spec := managedSpec(repo, root, wt, "work/gc-test", base)
			rep, err := Ensure(spec)
			if err != nil {
				t.Fatalf("Ensure: %v", err)
			}
			publishRemoteRef(t, repo, base, rep.Head)
			spec.AttemptID = rep.Provenance.AttemptID
			nested := filepath.Join(wt, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
				if status := runGit(t, wt, "status", "--porcelain"); status != "" {
					t.Fatalf("precondition: the worktree's own status = %q, want clean", status)
				}
			}

			report, cleanupErr := Cleanup(spec)
			if work == "" {
				if cleanupErr != nil || !report.Removed {
					t.Fatalf("Cleanup = %+v, %v; want the worktree removed", report, cleanupErr)
				}
				return
			}
			if cleanupErr == nil || report.Removed {
				t.Fatalf("Cleanup = %+v, %v; want a refusal that keeps %s", report, cleanupErr, work)
			}
			if !report.CleanupPending || report.Error == nil || report.Error.Code != CleanupErrorNestedCheckout {
				t.Fatalf("Cleanup report = %+v, want a structured %s cleanup_pending refusal", report, CleanupErrorNestedCheckout)
			}
			if !strings.Contains(report.Error.Message, nested) {
				t.Fatalf("Cleanup message = %q, want it to name %s", report.Error.Message, nested)
			}
			if _, err := os.Stat(wt); err != nil {
				t.Fatalf("Cleanup removed the worktree: %v", err)
			}
			intact(t)
		})
	}
}

// excludeNested makes every worktree of repo ignore a nested/ folder, through
// the repository's info/exclude, which its linked worktrees share.
func excludeNested(t *testing.T, repo string) {
	t.Helper()
	info := filepath.Join(repo, ".git", "info")
	if err := os.MkdirAll(info, 0o755); err != nil {
		t.Fatalf("mkdir %s: %v", info, err)
	}
	if err := os.WriteFile(filepath.Join(info, "exclude"), []byte("nested/\n"), 0o644); err != nil {
		t.Fatalf("write %s: %v", filepath.Join(info, "exclude"), err)
	}
}
