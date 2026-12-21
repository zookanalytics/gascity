package removalboundary

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/bazeltest"
)

// ownerDir is the directory of the package that removes gc's worktrees: its
// Remove walks a tree for nested work just before git removes it.
const ownerDir = "internal/worktree"

// gitDir is the directory of the package whose Git.WorktreeRemove runs
// `git worktree remove`. Only ownerDir calls that method, so gitDir may spell
// out the command.
const gitDir = "internal/git"

// removalScan is what scanRemovals found in a tree.
type removalScan struct {
	// files counts the Go files read.
	files int
	// ownerCalls counts the uses of a WorktreeRemove method in ownerDir.
	ownerCalls int
	// violations lists each reach for git's worktree removal outside the
	// package allowed to make it, as path:line: what it is.
	violations []string
}

// TestNoGitWorktreeRemoveOutsideWorktree holds gc's removals of a linked
// worktree to internal/worktree, whose Remove walks the tree for nested work
// in the same call, just before git removes it (internal/worktree/AGENTS.md).
// It reads every non-test Go file for the two ways Go code reaches git's
// removal:
//
//   - a call of a WorktreeRemove method, or a method value of one, through
//     internal/git's Git or through an interface, outside internal/worktree;
//   - the arguments "worktree", "remove" side by side, in a call or in a
//     composite literal, as a command line for git carries them, outside
//     internal/git.
//
// A declaration of a WorktreeRemove method, such as a seam's interface, is not
// a call. A command line held whole in one string, such as a shell line, is
// not read.
func TestNoGitWorktreeRemoveOutsideWorktree(t *testing.T) {
	s, err := scanRemovals(repoRoot())
	if err != nil {
		t.Fatalf("scanning the repository: %v", err)
	}
	if s.ownerCalls == 0 {
		t.Fatalf("read %d Go files and found no WorktreeRemove call in %s, which makes them, so the scan cannot see one anywhere else either", s.files, ownerDir)
	}
	t.Logf("read %d non-test Go files, with %d uses of WorktreeRemove in %s", s.files, s.ownerCalls, ownerDir)
	for _, v := range s.violations {
		t.Error(v)
	}
	if len(s.violations) > 0 {
		t.Error("remove a linked worktree through worktree.Remove (internal/worktree/remove.go), which walks it for nested work just before git removes it")
	}
}

// TestScanRemovalsFindsEachReachForGit plants each way Go code reaches git's
// worktree removal in a tree laid out as a worktree checkout, beside the forms
// the scan leaves alone, and checks that the scan reports exactly the first.
func TestScanRemovalsFindsEachReachForGit(t *testing.T) {
	root := t.TempDir()
	for rel, body := range map[string]string{
		"go.mod": "module example.com/fixture\n",
		// A worktree checkout's .git is a file, which must not stop the walk.
		".git":                        "gitdir: /nowhere\n",
		"internal/worktree/remove.go": "package worktree\n\nfunc Remove(r remover, p string) error {\n\treturn r.WorktreeRemove(p, false)\n}\n",
		"internal/git/git.go":         "package git\n\nfunc (g *Git) WorktreeRemove(path string, force bool) error {\n\treturn g.run([]string{\"worktree\", \"remove\", path}...)\n}\n",
		"cmd/gc/direct.go":            "package main\n\nfunc prune(p string) error {\n\treturn git.New(p).WorktreeRemove(p, true)\n}\n",
		"cmd/gc/value.go":             "package main\n\nvar remove = probe.WorktreeRemove\n",
		"cmd/gc/exec.go":              "package main\n\nfunc prune(p string) error {\n\treturn exec.Command(\"git\", \"-C\", p, \"worktree\", \"remove\", p).Run()\n}\n",
		"cmd/gc/args.go":              "package main\n\nvar args = []string{\"worktree\", \"remove\", \"--force\"}\n",
		"cmd/gc/seam.go":              "package main\n\ntype gitProbe interface {\n\tWorktreeRemove(path string, force bool) error\n}\n",
		"cmd/gc/hint.go":              "package main\n\nconst hint = \"remove it with git worktree remove <path>\"\n",
		"cmd/gc/direct_test.go":       "package main\n\nfunc prune(p string) error {\n\treturn git.New(p).WorktreeRemove(p, true)\n}\n",
		"cmd/gc/testdata/fixture.go":  "package fixture\n\nvar args = []string{\"worktree\", \"remove\"}\n",
		"nested/go.mod":               "module example.com/nested\n",
		"nested/args.go":              "package nested\n\nvar args = []string{\"worktree\", \"remove\"}\n",
	} {
		path := filepath.Join(root, filepath.FromSlash(rel))
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}

	s, err := scanRemovals(root)
	if err != nil {
		t.Fatalf("scanRemovals: %v", err)
	}
	want := []string{"cmd/gc/args.go:3:", "cmd/gc/direct.go:4:", "cmd/gc/exec.go:4:", "cmd/gc/value.go:3:"}
	if len(s.violations) != len(want) {
		t.Fatalf("violations = %q, want one at each of %q", s.violations, want)
	}
	for i, v := range s.violations {
		if !strings.HasPrefix(v, want[i]) {
			t.Errorf("violation %d = %q, want it at %s", i, v, want[i])
		}
	}
	if s.ownerCalls != 1 {
		t.Errorf("ownerCalls = %d, want the one call in internal/worktree/remove.go", s.ownerCalls)
	}
}

// repoRoot returns the repository root: the runfiles tree under Bazel, else
// the checkout this file sits in.
func repoRoot() string {
	if root := bazeltest.OverrideRoot(); root != "" {
		return root
	}
	_, filename, _, _ := runtime.Caller(0)
	return filepath.Join(filepath.Dir(filename), "..", "..", "..")
}

// scanRemovals reads every non-test Go file under root and reports each reach
// for git's worktree removal outside the package allowed to make it. It leaves
// out the directories Go's tools leave out of ./... (testdata, and a name
// starting with "." or "_"), vendor and node_modules, a checkout embedded in
// the tree, and another module.
func scanRemovals(root string) (removalScan, error) {
	var s removalScan
	fset := token.NewFileSet()
	err := filepath.WalkDir(root, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if path != root && skipDir(path, d.Name()) {
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return nil
		}
		rel, err := filepath.Rel(root, path)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		dir := filepath.ToSlash(filepath.Dir(rel))
		file, err := parser.ParseFile(fset, path, nil, parser.SkipObjectResolution)
		if err != nil {
			return err
		}
		s.files++
		report := func(n ast.Node, what string) {
			s.violations = append(s.violations, fmt.Sprintf("%s:%d: %s", rel, fset.Position(n.Pos()).Line, what))
		}
		ast.Inspect(file, func(n ast.Node) bool {
			switch n := n.(type) {
			case *ast.SelectorExpr:
				switch {
				case n.Sel.Name != "WorktreeRemove":
				case dir == ownerDir:
					s.ownerCalls++
				default:
					report(n, "uses WorktreeRemove, git's worktree removal, outside "+ownerDir)
				}
			case *ast.CallExpr:
				if dir != gitDir && namesWorktreeRemove(n.Args) {
					report(n, `passes "worktree", "remove" to a command outside `+gitDir)
				}
			case *ast.CompositeLit:
				if dir != gitDir && namesWorktreeRemove(n.Elts) {
					report(n, `lists "worktree", "remove" as a command's arguments outside `+gitDir)
				}
			}
			return true
		})
		return nil
	})
	sort.Strings(s.violations)
	return s, err
}

// skipDir reports whether the walk leaves out the directory at path, named
// name: one Go's tools leave out of ./..., vendor or node_modules, a checkout
// embedded in the tree (it holds .git), or another module (it holds go.mod).
func skipDir(path, name string) bool {
	switch {
	case name == "testdata", name == "vendor", name == "node_modules":
		return true
	case strings.HasPrefix(name, "."), strings.HasPrefix(name, "_"):
		return true
	}
	for _, marker := range []string{".git", "go.mod"} {
		if _, err := os.Lstat(filepath.Join(path, marker)); err == nil {
			return true
		}
	}
	return false
}

// namesWorktreeRemove reports whether exprs holds the string literals
// "worktree" and "remove" side by side, as git's command line does.
func namesWorktreeRemove(exprs []ast.Expr) bool {
	for i := 0; i+1 < len(exprs); i++ {
		if stringLiteral(exprs[i]) == "worktree" && stringLiteral(exprs[i+1]) == "remove" {
			return true
		}
	}
	return false
}

// stringLiteral returns the value of e when e is a string literal, else "".
func stringLiteral(e ast.Expr) string {
	lit, ok := e.(*ast.BasicLit)
	if !ok || lit.Kind != token.STRING {
		return ""
	}
	v, err := strconv.Unquote(lit.Value)
	if err != nil {
		return ""
	}
	return v
}
