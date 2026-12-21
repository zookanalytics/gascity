package main

import (
	"bytes"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/testutil"
)

// TestReapClosedBeadWorktrees_KeepsATreeHoldingNestedWork runs the reaper over
// a real, clean and pushed worktree of a closed bead whose ignored nested/
// folder holds work no other repository has. The tree's own status reads
// clean, and `git worktree remove` deletes ignored paths even without --force,
// so only the walk beneath the tree sees that work: the reaper protects the
// tree with a reason that names the path keeping it, and the work stays. With
// nothing beneath it, the tree is reaped.
func TestReapClosedBeadWorktrees_KeepsATreeHoldingNestedWork(t *testing.T) {
	cases := append([]testutil.NestedWork{""}, testutil.AllNestedWork...)
	for _, work := range cases {
		name := string(work)
		if work == "" {
			name = "nothing beneath it"
		}
		t.Run(name, func(t *testing.T) {
			cityPath, rigRoot := initReapRig(t)
			info := filepath.Join(rigRoot, ".git", "info")
			if err := os.MkdirAll(info, 0o755); err != nil {
				t.Fatalf("mkdir %s: %v", info, err)
			}
			if err := os.WriteFile(filepath.Join(info, "exclude"), []byte("nested/\n"), 0o644); err != nil {
				t.Fatalf("write info/exclude: %v", err)
			}
			wt := addClosedWorktree(t, rigRoot, cityPath, "builder", "ga-nest01")
			nested := filepath.Join(wt, "nested", "keep")
			var intact func(testing.TB)
			if work != "" {
				intact = testutil.PlantNestedWork(t, nested, work)
				if status := runGit(t, wt, "status", "--porcelain"); strings.TrimSpace(status) != "" {
					t.Fatalf("precondition: the tree's own status = %q, want clean", status)
				}
			}
			store := beads.NewMemStoreFrom(1, []beads.Bead{{ID: "ga-nest01", Status: "closed"}}, nil)
			injectLiveness(t, liveWorktreeState{scanned: true})

			var stderr bytes.Buffer
			report := reapClosedBeadWorktrees(cityPath, reapTestConfig(rigRoot), map[string]beads.Store{reapTestRigName: store}, nil, false, events.Discard, nil, &stderr)

			if work == "" {
				if len(report.Reaped) != 1 {
					t.Fatalf("Reaped = %+v, want the tree reaped\nstderr:\n%s", report.Reaped, stderr.String())
				}
				return
			}
			if len(report.Reaped) != 0 {
				t.Fatalf("Reaped = %+v, want the tree holding %s protected\nstderr:\n%s", report.Reaped, work, stderr.String())
			}
			if len(report.Protected) != 1 || !strings.Contains(report.Protected[0].Reason, nested) {
				t.Fatalf("Protected = %+v, want one entry whose reason names %s", report.Protected, nested)
			}
			if _, err := os.Stat(wt); err != nil {
				t.Fatalf("the reaper removed the tree: %v", err)
			}
			intact(t)
		})
	}
}
