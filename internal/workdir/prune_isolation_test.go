package workdir

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
)

func boolPtr(b bool) *bool { return &b }

// clearWorktreesRootEnv unsets the variables WorktreesRoot reads, so the
// worktrees root is <city>/.gc/worktrees whatever the test's environment
// holds.
func clearWorktreesRootEnv(t *testing.T) {
	t.Helper()
	for _, key := range []string{"GC_WORKTREES_DIR", "T3CODE_WORKTREES_DIR", "T3CODE_HOME"} {
		t.Setenv(key, "")
	}
}

// keeperAgent is a demo-rig agent whose sessions keep the folder dir names.
func keeperAgent(dir string) config.Agent {
	return config.Agent{Name: "keeper", Dir: "demo", WorkDir: dir, PruneWorkerDir: boolPtr(false)}
}

func TestValidatePrunedWorkDirIsolationRefusesASharedPrunedFolder(t *testing.T) {
	shared := ".gc/worktrees/{{.Rig}}/shared"
	perMember := ".gc/worktrees/{{.Rig}}/{{.AgentBase}}"
	tests := []struct {
		name     string
		agents   []config.Agent
		named    []config.NamedSession
		findings []string
	}{
		{
			name: "a pool seat prunes the folder another agent works in",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
				keeperAgent(shared),
			},
			findings: []string{
				`agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder; set prune_worker_dir = false on agent "demo/seat", or give each a work_dir of its own`,
			},
		},
		{
			name: "numbered pool instances prune the folder another agent works in",
			agents: []config.Agent{
				{Name: "pool", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(3)},
				keeperAgent(shared),
			},
			findings: []string{
				`agent "demo/pool" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder`,
			},
		},
		{
			name: "prune_worker_dir = true prunes a named session's folder",
			agents: []config.Agent{
				{Name: "lead", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1), PruneWorkerDir: boolPtr(true)},
				keeperAgent(shared),
			},
			named: []config.NamedSession{{Template: "lead", Dir: "demo"}},
			findings: []string{
				`agent "demo/lead" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder`,
			},
		},
		{
			name: "another agent works beneath the pruned folder",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/area", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/area/inner"),
			},
			findings: []string{
				`agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/area" when a session closes, and agent "demo/keeper" works in "<city>/.gc/worktrees/demo/area/inner" beneath it`,
			},
		},
		{
			name: "two agents that both prune one folder",
			agents: []config.Agent{
				{Name: "first", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
				{Name: "second", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
			},
			findings: []string{
				`agent "demo/first" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/second" works in the same folder`,
				`agent "demo/second" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/first" works in the same folder`,
			},
		},
		{
			name: "numbered pool instances prune the folder of the agent's own named session",
			agents: []config.Agent{
				{Name: "crew", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/crew", MaxActiveSessions: intPtr(3)},
			},
			named: []config.NamedSession{{Name: "lead", Template: "crew", Dir: "demo"}},
			findings: []string{
				`agent "demo/crew" prunes its session folder "<city>/.gc/worktrees/demo/crew" when a session closes, and its named session "demo/lead" works in the same folder`,
			},
		},
		{
			name: "a namepool member prunes the folder another agent works in",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: perMember, MaxActiveSessions: intPtr(2), NamepoolNames: []string{"ada", "bob"}},
				keeperAgent(".gc/worktrees/{{.Rig}}/bob"),
			},
			findings: []string{
				`agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/bob" when a session closes, and agent "demo/keeper" works in the same folder`,
			},
		},
		{
			name: "the last numbered member max_active_sessions allows prunes the folder another agent works in",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: perMember, MaxActiveSessions: intPtr(3)},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-3"),
			},
			findings: []string{
				`agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/worker-3" when a session closes, and agent "demo/keeper" works in the same folder`,
			},
		},
		{
			name: "a member of a pool with no max_active_sessions prunes a folder that holds another agent's",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: perMember},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-12/inner"),
			},
			findings: []string{
				`agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/worker-12" when a session closes, and agent "demo/keeper" works in "<city>/.gc/worktrees/demo/worker-12/inner" beneath it`,
			},
		},
		{
			name: "a pool seat prunes the folder a later numbered member works in",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/worker-4", MaxActiveSessions: intPtr(1)},
				{Name: "worker", Dir: "demo", WorkDir: perMember, MaxActiveSessions: intPtr(4), PruneWorkerDir: boolPtr(false)},
			},
			findings: []string{
				`agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/worker-4" when a session closes, and agent "demo/worker" works in the same folder`,
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearWorktreesRootEnv(t)
			cityPath := t.TempDir()
			cfg := &config.City{Agents: tt.agents, NamedSessions: tt.named, Rigs: demoRigs(cityPath)}

			err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
			if err == nil {
				t.Fatal("ValidatePrunedWorkDirIsolation = nil, want a refusal")
			}
			msg := withoutCityPath(err.Error(), cityPath)
			for _, want := range tt.findings {
				if !strings.Contains(msg, want) {
					t.Errorf("error does not report %q:\n%s", want, msg)
				}
			}
			if got := strings.Count(msg, " prunes its session folder "); got != len(tt.findings) {
				t.Errorf("error reports %d findings, want %d:\n%s", got, len(tt.findings), msg)
			}
		})
	}
}

func TestValidatePrunedWorkDirIsolationAcceptsFoldersNoPruneTakesFromAnother(t *testing.T) {
	shared := ".gc/worktrees/{{.Rig}}/shared"
	tests := []struct {
		name   string
		agents []config.Agent
		named  []config.NamedSession
		daemon config.DaemonConfig
	}{
		{
			name: "agents that share a folder and none prunes",
			agents: []config.Agent{
				{Name: "first", Dir: "demo", WorkDir: shared, PruneWorkerDir: boolPtr(false)},
				{Name: "second", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(3), PruneWorkerDir: boolPtr(false)},
			},
		},
		{
			name: "a pool seat a named session backs keeps its folder",
			agents: []config.Agent{
				{Name: "lead", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
				keeperAgent(shared),
			},
			named: []config.NamedSession{{Template: "lead", Dir: "demo"}},
		},
		{
			name: "a pool whose instances get their own folders",
			agents: []config.Agent{
				{Name: "pool", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/pool/{{.AgentBase}}", MaxActiveSessions: intPtr(3)},
				keeperAgent(".gc/worktrees/{{.Rig}}/keeper"),
			},
		},
		{
			name: "a numbered member past max_active_sessions",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/{{.AgentBase}}", MaxActiveSessions: intPtr(3)},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-4"),
			},
		},
		{
			name: "a namepool name past max_active_sessions",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/{{.AgentBase}}", MaxActiveSessions: intPtr(2), NamepoolNames: []string{"ada", "bob", "cy"}},
				keeperAgent(".gc/worktrees/{{.Rig}}/cy"),
			},
		},
		{
			name: "a shared folder outside the worktrees root",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", MaxActiveSessions: intPtr(1)},
				{Name: "other", Dir: "demo"},
			},
		},
		{
			name: "a pool seat working in the worktrees root itself",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/keeper"),
			},
		},
		{
			name: "auto_prune_worker_dir is off",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
				keeperAgent(shared),
			},
			daemon: config.DaemonConfig{AutoPruneWorkerDir: boolPtr(false)},
		},
		{
			name: "a work_dir that does not expand names no folder",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: "{{.NoSuchField}}", MaxActiveSessions: intPtr(1)},
				keeperAgent(shared),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearWorktreesRootEnv(t)
			cityPath := t.TempDir()
			cfg := &config.City{Agents: tt.agents, NamedSessions: tt.named, Rigs: demoRigs(cityPath), Daemon: tt.daemon}

			if err := ValidatePrunedWorkDirIsolation(cityPath, cfg); err != nil {
				t.Fatalf("ValidatePrunedWorkDirIsolation = %v, want nil", withoutCityPath(err.Error(), cityPath))
			}
		})
	}
}

// TestValidatePrunedWorkDirIsolationAcceptsACityOfPerInstanceFolders loads a
// config shaped like a working city: rig pools whose instances each get a
// folder under the worktrees root, rig singletons that named sessions back,
// provider agents with no work_dir, and a city pool whose folders lie outside
// the worktrees root.
func TestValidatePrunedWorkDirIsolationAcceptsACityOfPerInstanceFolders(t *testing.T) {
	clearWorktreesRootEnv(t)
	cityPath := t.TempDir()
	cfg := &config.City{
		Rigs: []config.Rig{
			{Name: "alpha", Path: filepath.Join(cityPath, "repos", "alpha")},
			{Name: "beta", Path: filepath.Join(cityPath, "repos", "beta")},
		},
		Agents: []config.Agent{
			{Name: "helper", WorkDir: ".gc/agents/{{.AgentBase}}", MaxActiveSessions: intPtr(3)},
			{Name: "coordinator", MaxActiveSessions: intPtr(1)},
			{Name: "claude"},
			{Name: "codex"},
		},
		NamedSessions: []config.NamedSession{{Template: "coordinator"}},
	}
	for _, rig := range []string{"alpha", "beta"} {
		cfg.Agents = append(cfg.Agents,
			config.Agent{Name: "worker", Dir: rig, WorkDir: ".gc/worktrees/{{.Rig}}/workers/{{.AgentBase}}", MinActiveSessions: intPtr(0), MaxActiveSessions: intPtr(4)},
			config.Agent{Name: "chat", Dir: rig, WorkDir: ".gc/worktrees/{{.Rig}}/chat/{{.AgentBase}}"},
			config.Agent{Name: "watcher", Dir: rig, WorkDir: ".gc/worktrees/{{.Rig}}/watcher", MaxActiveSessions: intPtr(1)},
			config.Agent{Name: "merger", Dir: rig, WorkDir: ".gc/worktrees/{{.Rig}}/merger/{{.AgentBase}}", MaxActiveSessions: intPtr(1)},
			config.Agent{Name: "claude", Dir: rig},
			config.Agent{Name: "codex", Dir: rig},
		)
		cfg.NamedSessions = append(cfg.NamedSessions,
			config.NamedSession{Template: "watcher", Dir: rig},
			config.NamedSession{Template: "merger", Dir: rig},
		)
	}

	if err := ValidatePrunedWorkDirIsolation(cityPath, cfg); err != nil {
		t.Fatalf("ValidatePrunedWorkDirIsolation = %v, want nil", withoutCityPath(err.Error(), cityPath))
	}
}

func TestValidatePrunedWorkDirIsolationComparesFoldersThroughSymlinks(t *testing.T) {
	clearWorktreesRootEnv(t)
	cityPath := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cityPath, ".gc", "worktrees", "demo", "shared"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(cityPath, ".gc", "worktrees", "demo"), filepath.Join(cityPath, "alias")); err != nil {
		t.Fatal(err)
	}
	cfg := &config.City{
		Agents: []config.Agent{
			{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
			keeperAgent("alias/shared"),
		},
		Rigs: demoRigs(cityPath),
	}

	err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
	if err == nil {
		t.Fatal("ValidatePrunedWorkDirIsolation = nil, want a refusal for a folder reached through a symlink")
	}
	if want := `agent "demo/keeper" works in the same folder`; !strings.Contains(withoutCityPath(err.Error(), cityPath), want) {
		t.Fatalf("error does not report %q: %v", want, err)
	}
}

func TestValidatePrunedWorkDirIsolationFollowsTheWorktreesRoot(t *testing.T) {
	clearWorktreesRootEnv(t)
	cityPath := t.TempDir()
	t.Setenv("GC_WORKTREES_DIR", filepath.Join(cityPath, "elsewhere"))
	cfg := &config.City{
		Agents: []config.Agent{
			{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
			keeperAgent(".gc/worktrees/{{.Rig}}/shared"),
			{Name: "moved", Dir: "demo", WorkDir: "elsewhere/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
			{Name: "neighbor", Dir: "demo", WorkDir: "elsewhere/{{.Rig}}/shared", PruneWorkerDir: boolPtr(false)},
		},
		Rigs: demoRigs(cityPath),
	}

	err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
	if err == nil {
		t.Fatal("ValidatePrunedWorkDirIsolation = nil, want a refusal beneath GC_WORKTREES_DIR")
	}
	msg := withoutCityPath(err.Error(), cityPath)
	if want := `agent "demo/moved" prunes its session folder "<city>/elsewhere/demo/shared"`; !strings.Contains(msg, want) {
		t.Errorf("error does not report %q:\n%s", want, msg)
	}
	if strings.Contains(msg, `"demo/seat"`) {
		t.Errorf("error reports a folder outside the worktrees root GC_WORKTREES_DIR sets:\n%s", msg)
	}
}

func TestValidatePrunedWorkDirIsolationErrorDoesNotHardcodeARoleName(t *testing.T) {
	clearWorktreesRootEnv(t)
	// The city path names every role. The scan reads the message with that
	// path removed, so a role word it finds is one the validator wrote.
	cityPath := "/" + strings.Join(knownRoleNames, "-")
	shared := ".gc/worktrees/{{.Rig}}/shared"
	cfg := &config.City{
		Agents: []config.Agent{
			{Name: "widget-runner", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(3)},
			{Name: "widget-keeper", Dir: "demo", WorkDir: shared, PruneWorkerDir: boolPtr(false)},
		},
		NamedSessions: []config.NamedSession{{Name: "widget-lead", Template: "widget-runner", Dir: "demo"}},
		Rigs:          demoRigs(cityPath),
	}

	err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
	if err == nil {
		t.Fatal("ValidatePrunedWorkDirIsolation = nil, want a refusal")
	}
	msg := strings.ToLower(withoutCityPath(err.Error(), cityPath))
	for _, role := range knownRoleNames {
		if strings.Contains(msg, role) {
			t.Fatalf("error message hardcodes role name %q: %v", role, msg)
		}
	}
}
