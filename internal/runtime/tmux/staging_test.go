package tmux

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/runtime"
)

func TestStageStartFilesSurfacesKiroPreservationWarning(t *testing.T) {
	t.Parallel()

	workDir := t.TempDir()
	packOverlay := t.TempDir()

	fallbackInstructions := filepath.Join(packOverlay, "per-provider", "kiro", "AGENTS.md")
	if err := os.MkdirAll(filepath.Dir(fallbackInstructions), 0o755); err != nil {
		t.Fatalf("mkdir Kiro overlay: %v", err)
	}
	if err := os.WriteFile(fallbackInstructions, []byte("fallback instructions"), 0o644); err != nil {
		t.Fatalf("write Kiro fallback instructions: %v", err)
	}
	projectInstructions := filepath.Join(workDir, "AGENTS.md")
	if err := os.WriteFile(projectInstructions, []byte("project instructions"), 0o600); err != nil {
		t.Fatalf("write project instructions: %v", err)
	}

	var warnings bytes.Buffer
	err := stageStartFiles(runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "kiro",
		PackOverlayDirs: []string{packOverlay},
	}, nil, &warnings)
	if err != nil {
		t.Fatalf("stageStartFiles: %v", err)
	}
	if got := warnings.String(); !strings.Contains(got, "overlay: preserving existing") || !strings.Contains(got, "AGENTS.md") {
		t.Fatalf("warnings = %q, want Kiro preservation warning", got)
	}
	data, err := os.ReadFile(projectInstructions)
	if err != nil {
		t.Fatalf("read AGENTS.md: %v", err)
	}
	if string(data) != "project instructions" {
		t.Fatalf("AGENTS.md = %q, want project instructions preserved", string(data))
	}
}

func TestStageStartFilesKeepsScaffoldOutOfSpawnerCWD(t *testing.T) {
	root := t.TempDir()
	sharedWorktree := filepath.Join(root, "shared-builder")
	beadSlug := "ga-ajw1no-1-as-a-maintainer-i-can-reproduce-stray-session-scaffold-leakage"
	leakedWorkDir := filepath.Join(sharedWorktree, beadSlug)
	workDir := filepath.Join(root, "city", ".gc", "worktrees", "gascity", "builder", beadSlug)
	packOverlay := filepath.Join(root, "city", "packs", "core", "overlay")

	writeTmuxScaffoldFixture(t, filepath.Join(packOverlay, ".claude", "skills", "triage", "SKILL.md"), "---\nname: triage\n---\n")
	writeTmuxScaffoldFixture(t, filepath.Join(packOverlay, ".codex", "hooks.json"), `{"hooks":{"SessionStart":[]}}`+"\n")
	writeTmuxScaffoldFixture(t, filepath.Join(packOverlay, ".gc", "settings.json"), "{}\n")
	if err := os.MkdirAll(workDir, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", workDir, err)
	}
	if err := os.MkdirAll(sharedWorktree, 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", sharedWorktree, err)
	}
	t.Chdir(sharedWorktree)

	var warnings bytes.Buffer
	err := stageStartFiles(runtime.Config{
		WorkDir:             workDir,
		ProviderName:        "codex",
		ProviderOverlayName: "codex",
		PackOverlayDirs:     []string{packOverlay},
	}, nil, &warnings)
	if err != nil {
		t.Fatalf("stageStartFiles: %v", err)
	}

	for _, rel := range []string{
		filepath.Join(".claude", "skills", "triage", "SKILL.md"),
		filepath.Join(".codex", "hooks.json"),
	} {
		if _, err := os.Stat(filepath.Join(workDir, rel)); err != nil {
			t.Errorf("target scaffold %s missing under workdir %q: %v", rel, workDir, err)
		}
	}
	// A top-level .gc/ in the overlay source is a runtime mirror and must never
	// be staged into a session workdir (overlay.skipRuntimeMirror). The session's
	// own .gc/settings.json is staged separately through the hook-file path, not
	// copied verbatim from the pack overlay.
	if _, err := os.Stat(filepath.Join(workDir, ".gc", "settings.json")); !os.IsNotExist(err) {
		t.Errorf("overlay .gc runtime mirror must not be staged under workdir %q (stat err = %v)", workDir, err)
	}
	if _, err := os.Stat(leakedWorkDir); err == nil {
		t.Fatalf("shared cwd contains stray bead-slug scaffold directory %q; scaffold must stay under %q", leakedWorkDir, workDir)
	} else if !os.IsNotExist(err) {
		t.Fatalf("stat leaked workdir %q: %v", leakedWorkDir, err)
	}
}

func writeTmuxScaffoldFixture(t *testing.T, path, content string) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatalf("MkdirAll(%q): %v", filepath.Dir(path), err)
	}
	if err := os.WriteFile(path, []byte(content), 0o644); err != nil {
		t.Fatalf("WriteFile(%q): %v", path, err)
	}
}

// FinishStaging runs once, on the work dir the start staged, after both the
// overlay files and the copy files are in place.
func TestStageStartFilesFinishesTheStagedWorkDir(t *testing.T) {
	t.Parallel()

	workDir := t.TempDir()
	packOverlay := t.TempDir()
	writeTmuxScaffoldFixture(t, filepath.Join(packOverlay, "per-provider", "codex", ".codex", "hooks.json"), `{"hooks":{}}`+"\n")
	copySrc := filepath.Join(t.TempDir(), "seed.txt")
	writeTmuxScaffoldFixture(t, copySrc, "seed\n")

	var finished []string
	finish := func(cfg runtime.Config) error {
		for _, rel := range []string{filepath.Join(".codex", "hooks.json"), "copied.txt"} {
			if _, err := os.Stat(filepath.Join(cfg.WorkDir, rel)); err != nil {
				t.Errorf("FinishStaging ran before %s was staged: %v", rel, err)
			}
		}
		finished = append(finished, cfg.WorkDir)
		return nil
	}
	var warnings bytes.Buffer
	err := stageStartFiles(runtime.Config{
		WorkDir:         workDir,
		ProviderName:    "codex",
		PackOverlayDirs: []string{packOverlay},
		CopyFiles:       []runtime.CopyEntry{{Src: copySrc, RelDst: "copied.txt"}},
	}, finish, &warnings)
	if err != nil {
		t.Fatalf("stageStartFiles: %v", err)
	}
	if want := []string{workDir}; !slices.Equal(finished, want) {
		t.Fatalf("FinishStaging ran for %q, want once for %q", finished, want)
	}
	if warnings.Len() != 0 {
		t.Errorf("warnings = %q, want none", warnings.String())
	}
}

// A FinishStaging error goes to the start's warnings and does not fail the
// staging, so the session starts on the files as staging left them.
func TestStageStartFilesWarnsOnFinishStagingError(t *testing.T) {
	t.Parallel()

	workDir := t.TempDir()
	var warnings bytes.Buffer
	err := stageStartFiles(runtime.Config{WorkDir: workDir}, func(runtime.Config) error {
		return errors.New("rebinding hooks: disk full")
	}, &warnings)
	if err != nil {
		t.Fatalf("stageStartFiles = %v, want nil: a FinishStaging error must not fail the start", err)
	}
	if got := warnings.String(); !strings.Contains(got, "rebinding hooks: disk full") || !strings.Contains(got, workDir) {
		t.Fatalf("warnings = %q, want the FinishStaging error and the work dir it ran on", got)
	}
}

// A start with no work dir stages no overlay, so there is nothing to finish.
func TestStageStartFilesSkipsFinishStagingWithoutWorkDir(t *testing.T) {
	t.Parallel()

	called := false
	err := stageStartFiles(runtime.Config{}, func(runtime.Config) error {
		called = true
		return nil
	}, io.Discard)
	if err != nil {
		t.Fatalf("stageStartFiles: %v", err)
	}
	if called {
		t.Fatal("FinishStaging ran for a start with no work dir")
	}
}

// Start runs FinishStaging on the staged work dir before pre_start runs and
// before it creates the session, so the session launches on finished files.
func TestStartFinishesStagingBeforePreStartAndCreate(t *testing.T) {
	confineStagedFiles(t)
	workDir, packOverlay := t.TempDir(), t.TempDir()
	writeTmuxScaffoldFixture(t, filepath.Join(packOverlay, "per-provider", "codex", ".codex", "hooks.json"), `{"hooks":{"SessionStart":[]}}`+"\n")
	marker := filepath.Join(t.TempDir(), "pre-start-ran")
	created := false
	fx := &heldNameTmux{
		createErr:   ErrSessionExists,
		paneCommand: "codex",
		liveToken:   heldNameToken,
	}
	fx.onCreate = func() { created = true }
	p := newHeldNameProvider(fx)
	var seen []string
	p.cfg.FinishStaging = func(cfg runtime.Config) error {
		_, stagedErr := os.Stat(filepath.Join(cfg.WorkDir, ".codex", "hooks.json"))
		_, preStartErr := os.Stat(marker)
		seen = append(seen, fmt.Sprintf("staged=%t pre_start=%t created=%t", stagedErr == nil, preStartErr == nil, created))
		return nil
	}
	cfg := heldNameConfig(false, []string{"codex"})
	cfg.Command = "codex"
	cfg.WorkDir = workDir
	cfg.ProviderName = "codex"
	cfg.PackOverlayDirs = []string{packOverlay}
	cfg.PreStart = []string{"touch " + marker}

	err := p.Start(context.Background(), "gc-test", cfg)

	t.Logf("tmux calls: %q", fx.calls)
	if !errors.Is(err, runtime.ErrSessionExists) {
		t.Fatalf("Start = %v, want runtime.ErrSessionExists from the held name", err)
	}
	if want := []string{"staged=true pre_start=false created=false"}; !slices.Equal(seen, want) {
		t.Fatalf("FinishStaging saw %q, want %q", seen, want)
	}
	if _, statErr := os.Stat(marker); statErr != nil {
		t.Fatalf("pre_start marker: %v, want pre_start to run after FinishStaging", statErr)
	}
}
