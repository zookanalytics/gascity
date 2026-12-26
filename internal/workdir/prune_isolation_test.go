package workdir

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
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
	var levels []string
	for d := 0; d <= 9; d++ {
		levels = append(levels, fmt.Sprintf("{{.AgentBase}}%d", d))
	}
	digitAtEveryLevel := ".gc/worktrees/" + strings.Join(levels, "/")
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
		{
			name: "a work_dir condition gives one member of a bounded pool the folder another agent works in",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: `.gc/worktrees/{{.Rig}}/{{if eq .AgentBase "worker-3"}}shared{{else}}{{.AgentBase}}{{end}}`, MaxActiveSessions: intPtr(3)},
				keeperAgent(shared),
			},
			findings: []string{
				`agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder`,
			},
		},
		{
			name: "a pool with no max_active_sessions whose work_dir writes a digit right after the name",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/{{.AgentBase}}0"},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-30"),
			},
			findings: []string{
				`agent "demo/worker" can run any number of pool sessions, and its work_dir ".gc/worktrees/{{.Rig}}/{{.AgentBase}}0" writes a digit right after the session's name, and each session's folder then names a session with a longer number, so gc cannot list the folders its sessions work in; set max_active_sessions on agent "demo/worker", or follow {{.Agent}} and {{.AgentBase}} in work_dir with a character that is not a digit`,
			},
		},
		{
			// Member 1's folder names members 10 to 19, theirs name 100 to
			// 199, and so on, so a scan for the pool's later members would
			// not end.
			name: "a lone pool with no max_active_sessions whose work_dir writes a digit after the name at every level",
			agents: []config.Agent{
				{Name: "worker", WorkDir: digitAtEveryLevel},
			},
			findings: []string{
				fmt.Sprintf(`agent "worker" can run any number of pool sessions, and its work_dir %q writes a digit right after the session's name`, digitAtEveryLevel),
			},
		},
		{
			name: "a pool with no max_active_sessions whose work_dir reads the name in a condition",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: `.gc/worktrees/{{.Rig}}/{{if eq .AgentBase "worker-7"}}shared{{else}}{{.AgentBase}}{{end}}`},
				keeperAgent(".gc/worktrees/{{.Rig}}/keeper"),
			},
			findings: []string{
				`agent "demo/worker" can run any number of pool sessions, and its work_dir ".gc/worktrees/{{.Rig}}/{{if eq .AgentBase \"worker-7\"}}shared{{else}}{{.AgentBase}}{{end}}" can read the session's name other than as {{.Agent}} or {{.AgentBase}}, such as in a condition, through dot or a variable, or inside range, with or template, so gc cannot list the folders its sessions work in; set max_active_sessions on agent "demo/worker", or use the name in work_dir only as {{.Agent}} or {{.AgentBase}}`,
			},
		},
		{
			name: "a pool with no max_active_sessions that keeps its folders reads the name in a condition while another agent prunes",
			agents: []config.Agent{
				{Name: "chat", Dir: "demo", WorkDir: `.gc/worktrees/{{.Rig}}/{{if eq .AgentBase "chat-2"}}lead{{else}}{{.AgentBase}}{{end}}`, PruneWorkerDir: boolPtr(false)},
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/seat", MaxActiveSessions: intPtr(1)},
			},
			findings: []string{
				`agent "demo/chat" can run any number of pool sessions, and its work_dir`,
			},
		},
		{
			name: "a later member's folder names a member of another pool",
			agents: []config.Agent{
				{Name: "x", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/c{{.AgentBase}}"},
				{Name: "cx", Dir: "demo", WorkDir: perMember, PruneWorkerDir: boolPtr(false)},
				keeperAgent(".gc/worktrees/{{.Rig}}/yx-5"),
			},
			findings: []string{
				`agent "demo/x" prunes its session folder "<city>/.gc/worktrees/demo/cx-1" when a session closes, and agent "demo/cx" works in the same folder`,
				`agent "demo/x" prunes its session folder "<city>/.gc/worktrees/demo/cx-5" when a session closes, and agent "demo/cx" works in the same folder`,
			},
		},
		{
			name: "a named session of a generic rig agent works in the folder another agent prunes",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: shared, MaxActiveSessions: intPtr(1)},
				{Name: "keeper", Scope: "rig", WorkDir: shared, PruneWorkerDir: boolPtr(false)},
			},
			named: []config.NamedSession{{Template: "keeper", Dir: "demo"}},
			findings: []string{
				`agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "keeper" works in the same folder`,
			},
		},
		{
			name: "a named session of a generic rig agent prunes the folder another agent works in",
			agents: []config.Agent{
				{Name: "lead", Scope: "rig", WorkDir: shared, MaxActiveSessions: intPtr(1), PruneWorkerDir: boolPtr(true)},
				keeperAgent(shared),
			},
			named: []config.NamedSession{{Template: "lead", Dir: "demo"}},
			findings: []string{
				`agent "lead" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder; set prune_worker_dir = false on agent "lead", or give each a work_dir of its own`,
			},
		},
		{
			name: "a generic rig agent's pool instances prune the folder of its named session in a rig",
			agents: []config.Agent{
				{Name: "crew", Scope: "rig", WorkDir: ".gc/worktrees/crew", MaxActiveSessions: intPtr(3)},
			},
			named: []config.NamedSession{{Name: "lead", Template: "crew", Dir: "demo"}},
			findings: []string{
				`agent "crew" prunes its session folder "<city>/.gc/worktrees/crew" when a session closes, and its named session "demo/lead" works in the same folder`,
			},
		},
		{
			name: "a named session created on demand under its one-session template's name works in the folder another agent prunes",
			agents: []config.Agent{
				{Name: "keeper", Scope: "rig", WorkDir: perMember, MaxActiveSessions: intPtr(1), PruneWorkerDir: boolPtr(false)},
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/keeper", MaxActiveSessions: intPtr(1)},
			},
			named: []config.NamedSession{{Name: "lead", Template: "keeper", Dir: "demo"}},
			findings: []string{
				`agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/keeper" when a session closes, and agent "keeper" works in the same folder`,
			},
		},
		{
			name: "a one-session template's own sessions prune the folder its named session gets when created on demand",
			agents: []config.Agent{
				{Name: "keeper", Scope: "rig", WorkDir: ".gc/worktrees/{{.AgentBase}}", MaxActiveSessions: intPtr(1)},
			},
			named: []config.NamedSession{{Name: "lead", Template: "keeper", Dir: "demo"}},
			findings: []string{
				`agent "keeper" prunes its session folder "<city>/.gc/worktrees/keeper" when a session closes, and its named session "demo/lead" works in the same folder`,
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
			if got := strings.Count(msg, "\n") + 1; got != len(tt.findings) {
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
		{
			name: "a pool with no max_active_sessions whose work_dir branches on another field",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: ".gc/worktrees/{{if .Rig}}{{.Rig}}/{{end}}{{.AgentBase}}"},
				keeperAgent(".gc/worktrees/{{.Rig}}/keeper"),
			},
		},
		{
			name: "a pool with no max_active_sessions whose work_dir reads the name in a condition while no session prunes",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: `.gc/worktrees/{{.Rig}}/{{if eq .AgentBase "worker-7"}}shared{{else}}{{.AgentBase}}{{end}}`, PruneWorkerDir: boolPtr(false)},
				keeperAgent(shared),
			},
		},
		{
			name: "a pool with no max_active_sessions whose work_dir writes a digit right after the name while no session prunes",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/{{.AgentBase}}0/{{.AgentBase}}1", PruneWorkerDir: boolPtr(false)},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-30"),
			},
		},
		{
			name: "a generic rig agent whose sessions all prune one folder, its named session's included",
			agents: []config.Agent{
				{Name: "lead", Scope: "rig", WorkDir: ".gc/worktrees/lead", MaxActiveSessions: intPtr(1), PruneWorkerDir: boolPtr(true)},
			},
			named: []config.NamedSession{{Template: "lead", Dir: "demo"}},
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

// TestValidatePrunedWorkDirIsolationRefusesALoadedNamedSessionOfAGenericRigAgent
// loads a city whose named session's template is a scope = "rig" agent with
// no dir, which the loader keeps without a rig and config.FindAgent copies
// into the named session's rig when the session starts.
func TestValidatePrunedWorkDirIsolationRefusesALoadedNamedSessionOfAGenericRigAgent(t *testing.T) {
	clearWorktreesRootEnv(t)
	cityPath := t.TempDir()
	files := map[string]string{
		"city.toml": `[workspace]
name = "test"

[[rigs]]
name = "demo"

[[agent]]
name = "seat"
dir = "demo"
start_command = "true"
max_active_sessions = 1
work_dir = ".gc/worktrees/{{.Rig}}/shared"

[[agent]]
name = "keeper"
scope = "rig"
start_command = "true"
prune_worker_dir = false
work_dir = ".gc/worktrees/{{.Rig}}/shared"

[[named_session]]
template = "keeper"
dir = "demo"
`,
		"pack.toml":     "[pack]\nname = \"test\"\nschema = 1\n",
		".gc/site.toml": fmt.Sprintf("[[rig]]\nname = \"demo\"\npath = %q\n", filepath.Join(cityPath, "repos", "demo")),
	}
	for name, body := range files {
		path := filepath.Join(cityPath, name)
		if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg, _, err := config.LoadWithIncludes(fsys.OSFS{}, filepath.Join(cityPath, "city.toml"))
	if err != nil {
		t.Fatalf("LoadWithIncludes: %v", err)
	}

	err = ValidatePrunedWorkDirIsolation(cityPath, cfg)
	want := `agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "keeper" works in the same folder`
	if err == nil {
		t.Fatalf("ValidatePrunedWorkDirIsolation = nil, want an error reporting %q", want)
	}
	if msg := withoutCityPath(err.Error(), cityPath); !strings.Contains(msg, want) {
		t.Fatalf("error does not report %q:\n%s", want, msg)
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
	perMember := ".gc/worktrees/{{.Rig}}/{{.AgentBase}}"
	tests := []struct {
		name string
		// folder is made under the worktrees root, and <city>/alias links
		// to target, beneath it.
		folder, target string
		agents         []config.Agent
		want           string
	}{
		{
			name:   "a folder reached through a symlinked parent",
			folder: "demo/shared",
			target: "demo",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
				keeperAgent("alias/shared"),
			},
			want: `agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder`,
		},
		{
			name:   "a symlink to the folder of a bounded pool's member",
			folder: "demo/worker-3",
			target: "demo/worker-3",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: perMember, MaxActiveSessions: intPtr(3)},
				keeperAgent("alias"),
			},
			want: `agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/worker-3" when a session closes, and agent "demo/keeper" works in the same folder`,
		},
		{
			name:   "a symlink to the folder of a member of a pool with no max_active_sessions",
			folder: "demo/worker-12",
			target: "demo/worker-12",
			agents: []config.Agent{
				{Name: "worker", Dir: "demo", WorkDir: perMember},
				keeperAgent("alias"),
			},
			want: `agent "demo/worker" prunes its session folder "<city>/.gc/worktrees/demo/worker-12" when a session closes, and agent "demo/keeper" works in the same folder`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearWorktreesRootEnv(t)
			cityPath := t.TempDir()
			worktrees := filepath.Join(cityPath, ".gc", "worktrees")
			if err := os.MkdirAll(filepath.Join(worktrees, tt.folder), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.Symlink(filepath.Join(worktrees, tt.target), filepath.Join(cityPath, "alias")); err != nil {
				t.Fatal(err)
			}
			cfg := &config.City{Agents: tt.agents, Rigs: demoRigs(cityPath)}

			err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
			if err == nil {
				t.Fatal("ValidatePrunedWorkDirIsolation = nil, want a refusal for a folder reached through a symlink")
			}
			if msg := withoutCityPath(err.Error(), cityPath); !strings.Contains(msg, tt.want) {
				t.Fatalf("error does not report %q:\n%s", tt.want, msg)
			}
		})
	}
}

// tempVolumeIgnoresCase reports whether the volume that holds the test's
// temporary folders finds a folder made there under its name written in
// other letter case. A test's city sits on that volume, so this is what the
// prune check learns when it asks the volume that holds the worktrees root.
func tempVolumeIgnoresCase(t *testing.T) bool {
	t.Helper()
	return tempVolumeTakesAsOne(t, "Probe", "PROBE")
}

// tempVolumeTakesAsOne reports whether the volume that holds the test's
// temporary folders finds a folder made there under the name made when it is
// looked up under the name other.
func tempVolumeTakesAsOne(t *testing.T, made, other string) bool {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, made), 0o755); err != nil {
		t.Fatal(err)
	}
	here, err := os.Stat(filepath.Join(dir, made))
	if err != nil {
		t.Fatal(err)
	}
	there, err := os.Stat(filepath.Join(dir, other))
	return err == nil && os.SameFile(here, there)
}

func TestValidatePrunedWorkDirIsolationComparesFoldersInTheVolumesLetterCase(t *testing.T) {
	tests := []struct {
		name   string
		agents []config.Agent
		// want is the finding on a volume that ignores letter case, where
		// the two paths name one folder. On a volume that keeps case they
		// name two folders, and the config loads. A case with no want loads
		// on both.
		want string
	}{
		{
			name: "a pool seat prunes the folder another agent names in other case",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/Shared"),
			},
			want: `agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/shared" when a session closes, and agent "demo/keeper" works in the same folder`,
		},
		{
			name: "another agent works beneath the pruned folder, named in other case",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/Area", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/area/inner"),
			},
			want: `agent "demo/seat" prunes its session folder "<city>/.gc/worktrees/demo/Area" when a session closes, and agent "demo/keeper" works in "<city>/.gc/worktrees/demo/area/inner" beneath it`,
		},
		{
			name: "a later member of a pool with no max_active_sessions prunes a folder another agent names in other case",
			agents: []config.Agent{
				{Name: "Worker", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/{{.AgentBase}}"},
				keeperAgent(".gc/worktrees/{{.Rig}}/worker-12"),
			},
			want: `agent "demo/Worker" prunes its session folder "<city>/.gc/worktrees/demo/Worker-12" when a session closes, and agent "demo/keeper" works in the same folder`,
		},
		{
			// The controller removes a folder only when its path lies
			// beneath the worktrees root as written, so it never removes
			// this one.
			name: "a folder beneath the worktrees root only in other case is not pruned",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".GC/worktrees/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
				keeperAgent(".GC/worktrees/{{.Rig}}/shared"),
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearWorktreesRootEnv(t)
			cityPath := t.TempDir()
			ignores := tempVolumeIgnoresCase(t)
			cfg := &config.City{Agents: tt.agents, Rigs: demoRigs(cityPath)}

			err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
			if tt.want == "" || !ignores {
				if err != nil {
					t.Fatalf("ValidatePrunedWorkDirIsolation = %v, want nil (the volume ignores letter case: %v)", withoutCityPath(err.Error(), cityPath), ignores)
				}
				return
			}
			if err == nil {
				t.Fatal("ValidatePrunedWorkDirIsolation = nil on a volume that ignores letter case, want a refusal")
			}
			if msg := withoutCityPath(err.Error(), cityPath); !strings.Contains(msg, tt.want) {
				t.Fatalf("error does not report %q:\n%s", tt.want, msg)
			}
		})
	}
}

func TestValidatePrunedWorkDirIsolationComparesTheSpellingsTheVolumeTakesForOneName(t *testing.T) {
	const keeps = `when a session closes, and agent "demo/keeper" works in the same folder`
	tests := []struct {
		name   string
		agents []config.Agent
		// made and other are the two spellings the case turns on. Where the
		// volume that holds the test's city takes them for one name, the
		// check refuses the config with want. Where it keeps them apart, the
		// config loads. A case with no want loads on every volume.
		made, other string
		want        string
		// worktrees, when set, moves the worktrees root to this folder of the
		// city.
		worktrees string
	}{
		{
			name: "a pool seat prunes the folder another agent names with a letter's decomposed form",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/caf\u00e9", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/cafe\u0301"),
			},
			made:  "caf\u00e9",
			other: "cafe\u0301",
			want:  fmt.Sprintf(`agent "demo/seat" prunes its session folder %q %s`, "<city>/.gc/worktrees/demo/caf\u00e9", keeps),
		},
		{
			name: "another agent works beneath the pruned folder, named with a letter's composed form",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/cafe\u0301", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/caf\u00e9/inner"),
			},
			made:  "cafe\u0301",
			other: "caf\u00e9",
			want: fmt.Sprintf(`agent "demo/seat" prunes its session folder %q when a session closes, and agent "demo/keeper" works in %q beneath it`,
				"<city>/.gc/worktrees/demo/cafe\u0301", "<city>/.gc/worktrees/demo/caf\u00e9/inner"),
		},
		{
			name: "a pool seat prunes the folder another agent names with ss for \u00df",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/ma\u00dfe", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/MASSE"),
			},
			made:  "ma\u00dfe",
			other: "MASSE",
			want:  fmt.Sprintf(`agent "demo/seat" prunes its session folder %q %s`, "<city>/.gc/worktrees/demo/ma\u00dfe", keeps),
		},
		{
			// Case folding alone writes these two Cherokee letters apart,
			// and lower case after it writes both as the small letter.
			name: "a pool seat prunes the folder another agent names with a Cherokee small letter",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/\u13a0", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/\uab70"),
			},
			made:  "\u13a0",
			other: "\uab70",
			want:  fmt.Sprintf(`agent "demo/seat" prunes its session folder %q %s`, "<city>/.gc/worktrees/demo/\u13a0", keeps),
		},
		{
			name: "a pool seat prunes the folder another agent names in other case and with a letter's decomposed form",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/Caf\u00c9", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/cafe\u0301"),
			},
			made:  "Caf\u00c9",
			other: "cafe\u0301",
			want:  fmt.Sprintf(`agent "demo/seat" prunes its session folder %q %s`, "<city>/.gc/worktrees/demo/Caf\u00c9", keeps),
		},
		{
			// Case folding writes İ as i and a combining dot, so İ and i
			// stay two names.
			name: "a pool seat beside another agent whose folder's name differs in a dotted capital I",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: ".gc/worktrees/{{.Rig}}/d\u0130r", MaxActiveSessions: intPtr(1)},
				keeperAgent(".gc/worktrees/{{.Rig}}/dir"),
			},
			made:  "d\u0130r",
			other: "dir",
		},
		{
			// The controller removes a folder only when its path lies
			// beneath the worktrees root as written, so it never removes
			// this one.
			name: "a folder beneath the worktrees root only with a letter's other form is not pruned",
			agents: []config.Agent{
				{Name: "seat", Dir: "demo", WorkDir: "cafe\u0301/{{.Rig}}/shared", MaxActiveSessions: intPtr(1)},
				keeperAgent("cafe\u0301/{{.Rig}}/shared"),
			},
			made:      "caf\u00e9",
			other:     "cafe\u0301",
			worktrees: "caf\u00e9",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			clearWorktreesRootEnv(t)
			cityPath := t.TempDir()
			if tt.worktrees != "" {
				t.Setenv("GC_WORKTREES_DIR", filepath.Join(cityPath, tt.worktrees))
			}
			one := tempVolumeTakesAsOne(t, tt.made, tt.other)
			cfg := &config.City{Agents: tt.agents, Rigs: demoRigs(cityPath)}

			err := ValidatePrunedWorkDirIsolation(cityPath, cfg)
			switch {
			case one && tt.want != "":
				if err == nil {
					t.Fatalf("ValidatePrunedWorkDirIsolation = nil on a volume that takes %+q and %+q for one name, want a refusal", tt.made, tt.other)
				}
				if msg := withoutCityPath(err.Error(), cityPath); !strings.Contains(msg, tt.want) {
					t.Fatalf("error does not report %q:\n%s", tt.want, msg)
				}
			case runtime.GOOS != "darwin" && tempVolumeIgnoresCase(t):
				// Outside macOS a volume that ignores letter case can compare
				// case by narrower rules than Unicode case folding, and the
				// check then refuses two names such a volume keeps apart.
			case err != nil:
				t.Fatalf("ValidatePrunedWorkDirIsolation = %v, want nil (the volume takes %+q and %+q for one name: %v)",
					withoutCityPath(err.Error(), cityPath), tt.made, tt.other, one)
			}
		})
	}
}

func TestVolumeFoldPutsALettersUnicodeFormsInOneOnlyOnMacOS(t *testing.T) {
	root := t.TempDir()
	for _, tt := range []struct {
		goos string
		want bool
	}{{"darwin", true}, {"linux", false}, {"windows", false}} {
		fold := volumeFold(root, tt.goos)
		if got := fold("caf\u00e9") == fold("cafe\u0301"); got != tt.want {
			t.Errorf("volumeFold(root, %q) compares a composed and a decomposed \u00e9 as one = %v, want %v", tt.goos, got, tt.want)
		}
	}
}

func TestRendersNameVerbatim(t *testing.T) {
	tests := []struct {
		spec string
		want bool
	}{
		{"", true},
		{".gc/worktrees/fixed", true},
		{".gc/worktrees/{{.Rig}}/{{.AgentBase}}", true},
		{"{{.CityRoot}}/sessions/{{.Agent}}", true},
		{".gc/worktrees/{{if .Rig}}{{.Rig}}/{{end}}{{.AgentBase}}", true},
		{`{{.Rig | printf "%s"}}/{{.AgentBase}}`, true},
		{"{{/* the member's own folder */}}{{.AgentBase}}", true},
		{"{{.NoSuchField}", true},
		{`{{if eq .AgentBase "worker-3"}}shared{{else}}{{.AgentBase}}{{end}}`, false},
		{`{{if .Rig}}a{{else if eq .Agent "demo/worker-3"}}b{{end}}`, false},
		{`{{printf "%s" .AgentBase}}`, false},
		{`{{.AgentBase | printf "%s"}}`, false},
		{"{{slice .AgentBase 0 6}}", false},
		{"{{len .Agent}}", false},
		{"{{with .Rig}}{{.}}/{{end}}{{.AgentBase}}", false},
		{"{{$name := .AgentBase}}{{$name}}", false},
		{"{{$.AgentBase}}", false},
		{"{{.}}", false},
		{`{{define "x"}}{{.AgentBase}}{{end}}{{template "x" .}}`, false},
	}
	for _, tt := range tests {
		if got := rendersNameVerbatim(tt.spec); got != tt.want {
			t.Errorf("rendersNameVerbatim(%q) = %v, want %v", tt.spec, got, tt.want)
		}
	}
}

func TestWritesDigitAfterName(t *testing.T) {
	clearWorktreesRootEnv(t)
	cityPath := t.TempDir()
	rigs := []config.Rig{
		{Name: "demo", Path: filepath.Join(cityPath, "repos", "demo")},
		{Name: "7up", Path: filepath.Join(cityPath, "repos", "7up")},
	}
	tests := []struct {
		dir  string
		spec string
		want bool
	}{
		{"demo", "", false},
		{"", "", false},
		{"demo", ".gc/worktrees/fixed1", false},
		{"demo", ".gc/worktrees/{{.Rig}}/{{.AgentBase}}", false},
		{"demo", ".gc/worktrees/{{.Rig}}/{{.AgentBase}}-0", false},
		{"demo", "{{.CityRoot}}/sessions/{{.Agent}}/x1", false},
		{"demo", "{{.NoSuchField}}", false},
		{"demo", ".gc/worktrees/{{.Rig}}/{{.AgentBase}}0", true},
		{"demo", ".gc/worktrees/{{.Agent}}7/inner", true},
		{"demo", ".gc/worktrees/{{.AgentBase}}/{{.AgentBase}}1", true},
		{"demo", ".gc/worktrees/{{if .Rig}}{{.AgentBase}}{{end}}5", true},
		{"7up", ".gc/worktrees/{{.AgentBase}}{{.Rig}}", true},
	}
	for _, tt := range tests {
		a := config.Agent{Name: "worker", Dir: tt.dir, WorkDir: tt.spec}
		if got := writesDigitAfterName(cityPath, "test", a, rigs); got != tt.want {
			t.Errorf("writesDigitAfterName(dir %q, work_dir %q) = %v, want %v", tt.dir, tt.spec, got, tt.want)
		}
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
