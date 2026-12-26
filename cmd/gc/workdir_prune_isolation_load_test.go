package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
)

// prunedSharedWorkDirAgents is a city.toml agent section in which the pool
// seat "seat" prunes the folder the agent "keeper" works in, which
// workdir.ValidatePrunedWorkDirIsolation refuses.
const prunedSharedWorkDirAgents = `
[[agent]]
name = "seat"
start_command = "true"
work_dir = ".gc/worktrees/shared"
max_active_sessions = 1

[[agent]]
name = "keeper"
start_command = "true"
work_dir = ".gc/worktrees/shared"
prune_worker_dir = false
`

// prunedSharedWorkDirFinding is the start of the refusal of
// prunedSharedWorkDirAgents.
const prunedSharedWorkDirFinding = `agent "seat" prunes its session folder`

// unsetWorktreesRootEnv unsets the variables workdir.WorktreesRoot reads, so
// the worktrees root is the city's own .gc/worktrees.
func unsetWorktreesRootEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"GC_WORKTREES_DIR", "T3CODE_WORKTREES_DIR", "T3CODE_HOME"} {
		t.Setenv(key, "")
	}
}

func TestTryReloadConfigRefusesAPrunedSharedWorkDir(t *testing.T) {
	clearGCEnv(t)
	unsetWorktreesRootEnv(t)
	dir := t.TempDir()
	tomlPath := filepath.Join(dir, "city.toml")
	if err := os.WriteFile(tomlPath, []byte("[workspace]\nname = \"test\"\n"+prunedSharedWorkDirAgents), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "pack.toml"), []byte("[pack]\nname = \"test\"\nschema = 1\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	_, err := tryReloadConfig(tomlPath, "test", dir)
	if err == nil || !strings.Contains(err.Error(), "validating agents: "+prunedSharedWorkDirFinding) {
		t.Fatalf("tryReloadConfig error = %v, want the pruned shared work_dir refusal", err)
	}
}

func TestConfigShowValidateRefusesAPrunedSharedWorkDir(t *testing.T) {
	clearGCEnv(t)
	unsetWorktreesRootEnv(t)
	cityPath := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cityPath, ".gc"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeCityToml(t, cityPath, "[workspace]\nname = \"test-city\"\n"+prunedSharedWorkDirAgents)
	t.Chdir(cityPath)
	t.Setenv("GC_CITY_PATH", cityPath)

	var stdout, stderr bytes.Buffer
	if code := run([]string{"config", "show", "--validate"}, &stdout, &stderr); code == 0 {
		t.Fatalf("run(config show --validate) = 0, want nonzero; stdout=%q stderr=%q", stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), prunedSharedWorkDirFinding) {
		t.Fatalf("stderr = %q, want it to contain %q", stderr.String(), prunedSharedWorkDirFinding)
	}
}

func TestStartRefusesAPrunedSharedWorkDir(t *testing.T) {
	clearGCEnv(t)
	unsetWorktreesRootEnv(t)
	cityPath := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cityPath, ".gc"), 0o755); err != nil {
		t.Fatal(err)
	}
	writeCityToml(t, cityPath, "[workspace]\nname = \"test-city\"\n\n[beads]\nprovider = \"file\"\n"+prunedSharedWorkDirAgents)
	oldDry := dryRunMode
	t.Cleanup(func() { dryRunMode = oldDry })
	dryRunMode = true

	var stdout, stderr bytes.Buffer
	if code := doStartStandalone([]string{cityPath}, false, &stdout, &stderr); code != 1 {
		t.Fatalf("doStartStandalone exit = %d, want 1\nstdout:\n%s\nstderr:\n%s", code, stdout.String(), stderr.String())
	}
	if want := "gc start: " + prunedSharedWorkDirFinding; !strings.Contains(stderr.String(), want) {
		t.Fatalf("stderr = %q, want it to contain %q", stderr.String(), want)
	}
}

func TestPrepareCityForSupervisorRefusesAPrunedSharedWorkDir(t *testing.T) {
	clearGCEnv(t)
	unsetWorktreesRootEnv(t)
	cityPath := t.TempDir()
	cfg := config.DefaultCity("test-city")
	cfg.Agents = []config.Agent{
		{Name: "seat", StartCommand: "true", WorkDir: ".gc/worktrees/shared", MaxActiveSessions: intPtr(1)},
		{Name: "keeper", StartCommand: "true", WorkDir: ".gc/worktrees/shared", PruneWorkerDir: boolPtr(false)},
	}

	err := prepareCityForSupervisor(cityPath, "test-city", &cfg, io.Discard, nil)
	if err == nil || !strings.Contains(err.Error(), "validate agents: "+prunedSharedWorkDirFinding) {
		t.Fatalf("prepareCityForSupervisor error = %v, want the pruned shared work_dir refusal", err)
	}
}
