package main

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/agentutil"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/session/sessiontest"
	"github.com/gastownhall/gascity/internal/shellquote"
)

// contractPromptBody is a distinctive startup prompt body; every launch builder
// must carry it to the session through exactly one mechanism.
const contractPromptBody = "CONTRACT PROMPT BODY: claim your assigned work and run it to completion."

// launchMode names the three ways a launch relates to a session's conversation.
// The reconciler derives its create-vs-resume decision from these session
// fields; the worker resolvers see the same fields on session.Info.
type launchMode struct {
	name        string
	startedHash string
	sessionKey  string
	wakeMode    string
	// systemPromptKey is the session's record of the conversation that began
	// with the prompt in its system prompt.
	systemPromptKey string
}

var launchModes = []launchMode{
	{name: "first start"},
	{name: "resume with key", startedHash: "cfg", sessionKey: "warm"},
	{name: "forceFresh", startedHash: "cfg", sessionKey: "warm", wakeMode: "fresh"},
}

// contractCity is a city with one agent named worker. promptBody is the agent's
// prompt_template content; empty means the agent has no prompt template.
type contractCity struct {
	path     string
	cfg      *config.City
	resolved *config.ResolvedProvider
}

func newContractCity(t *testing.T, promptBody string) contractCity {
	t.Helper()
	cityPath := t.TempDir()
	if err := os.MkdirAll(filepath.Join(cityPath, ".gc"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(cityPath, ".gc", "settings.json"), []byte(`{}`), 0o644); err != nil {
		t.Fatal(err)
	}
	agent := config.Agent{Name: "worker", Provider: "claude"}
	if promptBody != "" {
		if err := os.MkdirAll(filepath.Join(cityPath, "prompts"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(cityPath, "prompts", "worker.template.md"), []byte(promptBody), 0o644); err != nil {
			t.Fatal(err)
		}
		agent.PromptTemplate = "prompts/worker.template.md"
	}
	cfg := &config.City{
		Workspace: config.Workspace{Name: "test-city"},
		Agents:    []config.Agent{agent},
		Providers: map[string]config.ProviderSpec{"claude": config.BuiltinProviders()["claude"]},
	}
	resolved, err := config.ResolveProvider(&cfg.Agents[0], &cfg.Workspace, cfg.Providers, func(name string) (string, error) { return name, nil })
	if err != nil {
		t.Fatalf("ResolveProvider: %v", err)
	}
	return contractCity{path: cityPath, cfg: cfg, resolved: resolved}
}

// controllerState returns the controller state whose launch planner the API's
// worker factories install (PlanSessionLaunch), over an empty city store. It is
// a literal on purpose: newControllerState opens the city's bead store, which
// starts a Dolt server that outlives the test.
func (c contractCity) controllerState() *controllerState {
	return &controllerState{cityPath: c.path, cfg: c.cfg, cityBeadStore: beads.NewMemStore()}
}

// launchResolverFor resolves a session row of the city at cityPath under cfg
// as the CLI's and the API's launches do (resolveLaunchTemplate), over the
// city's own build params with no session provider and no session store.
func launchResolverFor(cityPath string, cfg *config.City) func(session.Info, time.Time) templateResolution {
	return func(info session.Info, now time.Time) templateResolution {
		return resolveLaunchTemplate(newAgentBuildParams(loadedCityName(cfg, cityPath), cityPath, cfg, nil, now.UTC(), nil, io.Discard), info, now)
	}
}

// callerResume is hints as the session Manager's launch hook settles a
// caller's resume of the session described by info in the city at cityPath
// under cfg, with no work waiting for the session.
func callerResume(t *testing.T, cityPath string, cfg *config.City, info session.Info, hints runtime.Config) runtime.Config {
	t.Helper()
	noWork := func(session.Info) (bool, error) { return false, nil }
	got, err := startupPromptCity{path: cityPath, cfg: cfg, resolve: launchResolverFor(cityPath, cfg)}.launchHints(noWork)(context.Background(), info, session.PersistedResponse{}, hints)
	if err != nil {
		t.Fatalf("launchHints: %v", err)
	}
	return got
}

func (c contractCity) sessionInfo(mode launchMode) session.Info {
	return session.Info{
		Template:               "worker",
		WorkDir:                c.path,
		SessionKey:             mode.sessionKey,
		StartedConfigHash:      mode.startedHash,
		WakeMode:               mode.wakeMode,
		SystemPromptSessionKey: mode.systemPromptKey,
	}
}

// launchBuilder builds the runtime.Config of one gc-managed launch of the
// contract city's worker session.
type launchBuilder struct {
	name  string
	build func(t *testing.T, c contractCity, mode launchMode, prompt string) runtime.Config
}

var launchBuilders = []launchBuilder{
	{name: "reconciler", build: reconcilerLaunch},
	{name: "CLI worker resume", build: cliWorkerResumeLaunch},
	{name: "API worker resume", build: apiWorkerResumeLaunch},
}

// reconcilerLaunch covers both reconciler launch builders: buildPreparedStart
// creates or resumes depending on the session bead's state.
func reconcilerLaunch(t *testing.T, _ contractCity, mode launchMode, prompt string) runtime.Config {
	t.Helper()
	return reconcilerLaunchOf(t, TemplateParams{TemplateName: "worker", SessionName: "worker", Command: "claude", Prompt: prompt}, mode)
}

// reconcilerLaunchOf is buildPreparedStart's launch of tp for a session in
// mode.
func reconcilerLaunchOf(t *testing.T, tp TemplateParams, mode launchMode) runtime.Config {
	t.Helper()
	store := beads.NewMemStore()
	meta := map[string]string{"session_name": "worker", "template": "worker", "state": "asleep"}
	if mode.startedHash != "" {
		meta["started_config_hash"] = mode.startedHash
	}
	if mode.sessionKey != "" {
		meta["session_key"] = mode.sessionKey
	}
	if mode.wakeMode != "" {
		meta["wake_mode"] = mode.wakeMode
	}
	if mode.systemPromptKey != "" {
		meta[session.SystemPromptSessionKeyMetadataKey] = mode.systemPromptKey
	}
	bead, err := store.Create(beads.Bead{Title: "worker", Type: sessionBeadType, Labels: []string{sessionBeadLabel}, Metadata: meta})
	if err != nil {
		t.Fatalf("Create(session): %v", err)
	}
	candidate := startCandidate{
		info: sessiontest.SeedBead(t, bead),
		tp:   tp,
	}
	prepared, _, err := buildPreparedStart(candidate, &config.City{}, store)
	if err != nil {
		t.Fatalf("buildPreparedStart: %v", err)
	}
	return prepared.cfg
}

// cliWorkerResumeLaunch is a CLI worker handle's resume of the session in
// mode with no work waiting for it, a caller's: the handle's hints, which
// carry no startup text, settled through the session Manager's launch hook.
func cliWorkerResumeLaunch(t *testing.T, c contractCity, mode launchMode, _ string) runtime.Config {
	t.Helper()
	info := c.sessionInfo(mode)
	resolved, err := resolvedWorkerRuntimeWithConfig(c.path, c.cfg, info, "")
	if err != nil {
		t.Fatalf("resolvedWorkerRuntimeWithConfig: %v", err)
	}
	if resolved == nil {
		t.Fatal("resolvedWorkerRuntimeWithConfig() = nil")
	}
	return callerResume(t, c.path, c.cfg, info, resolved.Hints)
}

// apiWorkerResumeLaunch is the API's resume of the session in mode with no
// work waiting for it, a caller's: the controller state's launch planner
// settling a caller's hints.
func apiWorkerResumeLaunch(t *testing.T, c contractCity, mode launchMode, _ string) runtime.Config {
	t.Helper()
	hints := runtime.Config{WorkDir: c.path, Env: map[string]string{"KEEP": "me"}}
	got, err := c.controllerState().PlanSessionLaunch(context.Background(), c.sessionInfo(mode), session.PersistedResponse{}, hints)
	if err != nil {
		t.Fatalf("PlanSessionLaunch: %v", err)
	}
	return got
}

// carriedThroughArgv reports whether the prompt rides in the launch command's
// argv suffix, unquoting it the way a shell would.
func carriedThroughArgv(cfg runtime.Config, prompt string) bool {
	if cfg.PromptSuffix == "" {
		return false
	}
	parts := shellquote.Split(cfg.PromptSuffix)
	return len(parts) > 0 && strings.Contains(parts[0], prompt)
}

// TestStartupPromptContractEveryLaunchBuilderDeliversPrompt is the guard against
// the launch-population gap (ga-4k4zfk): for a prompted agent, every gc-managed
// launch builder, in every launch mode, must carry the prompt through exactly one
// of argv or the nudge AND set the delivered marker. The forbidden combination
// is a non-empty prompt with no payload and no marker: that launch leaves the
// SessionStart hook as the only carrier, and the provider truncates a large hook
// payload.
func TestStartupPromptContractEveryLaunchBuilderDeliversPrompt(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	for _, builder := range launchBuilders {
		for _, mode := range launchModes {
			t.Run(builder.name+"/"+mode.name, func(t *testing.T) {
				cfg := builder.build(t, city, mode, contractPromptBody)

				argv := carriedThroughArgv(cfg, contractPromptBody)
				nudge := strings.Contains(cfg.Nudge, contractPromptBody)
				marked := cfg.Env[startupPromptDeliveredEnv] == "1"

				if argv == nudge {
					t.Errorf("prompt must ride exactly one of argv or nudge, got argv=%v nudge=%v (PromptSuffix=%q PromptFlag=%q Nudge=%q)",
						argv, nudge, abbreviate(cfg.PromptSuffix), cfg.PromptFlag, abbreviate(cfg.Nudge))
				}
				if !marked {
					t.Errorf("a launch that carries the prompt must set %s=1, got %q", startupPromptDeliveredEnv, cfg.Env[startupPromptDeliveredEnv])
				}
				if !argv && !nudge && !marked {
					t.Errorf("non-empty prompt with no payload and no marker: the SessionStart hook would be the sole carrier")
				}
			})
		}
	}
}

// TestStartupPromptContractWorkerResumeCarriesPromptInNudgeNotArgv pins the
// mechanism for the two worker resume builders: they only run with a resume
// command, so the prompt must never ride in argv behind it.
func TestStartupPromptContractWorkerResumeCarriesPromptInNudgeNotArgv(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	for _, builder := range launchBuilders {
		if builder.name == "reconciler" {
			continue
		}
		for _, mode := range launchModes {
			t.Run(builder.name+"/"+mode.name, func(t *testing.T) {
				cfg := builder.build(t, city, mode, contractPromptBody)
				if cfg.PromptSuffix != "" || cfg.PromptFlag != "" {
					t.Errorf("worker resume must not carry the prompt in argv, got PromptSuffix=%q PromptFlag=%q", abbreviate(cfg.PromptSuffix), cfg.PromptFlag)
				}
				if !strings.Contains(cfg.Nudge, contractPromptBody) {
					t.Errorf("worker resume must carry the prompt in the nudge, got %q", abbreviate(cfg.Nudge))
				}
			})
		}
	}
}

// TestStartupPromptContractSystemPromptRidesEveryLaunch pins the system-prompt
// carrier for every launch builder on a provider that declares the flag: every
// launch, fresh and resumed, passes the rendered prompt as the system prompt
// file and is marked delivered, so the SessionStart hook never carries it. The
// prompt also rides the first turn wherever the launch cannot show that the
// conversation's recorded system prompt holds it: a resume of a conversation
// begun without the record, and every worker resume of one, wake_mode=fresh
// included. A reconciler fresh start's first message and a wake of a recorded
// conversation are the opener, and a worker resume of a recorded
// conversation, which is a caller's, types nothing.
func TestStartupPromptContractSystemPromptRidesEveryLaunch(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	city := newContractCity(t, contractPromptBody)
	beacon := runtime.FormatBeaconAt("test-city", "worker", false, time.Time{})
	reconciler := func(t *testing.T, c contractCity, mode launchMode, prompt string) runtime.Config {
		t.Helper()
		return reconcilerLaunchOf(t, TemplateParams{
			TemplateName: "worker", SessionName: "worker", Command: "claude",
			Prompt: beacon + "\n\n" + prompt, Beacon: beacon, ResolvedProvider: c.resolved,
		}, mode)
	}
	builders := []launchBuilder{{name: "reconciler", build: reconciler}, launchBuilders[1], launchBuilders[2]}
	modes := []struct {
		mode launchMode
		// opener says the reconciler's first turn is the opener alone, and
		// workerNothing that the worker resolvers type nothing; otherwise the
		// launch replays the prompt.
		opener, workerNothing bool
	}{
		{mode: launchModes[0], opener: true},
		{mode: launchModes[1]},
		{mode: launchModes[2], opener: true},
		{mode: launchMode{name: "resume of a system-prompt conversation", startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}, opener: true, workerNothing: true},
	}
	for _, builder := range builders {
		for _, m := range modes {
			if builder.name != "reconciler" && m.mode.startedHash == "" {
				// The worker resolvers resume; a first start is the reconciler's.
				continue
			}
			wantOpener, wantNothing := m.opener, false
			if builder.name != "reconciler" {
				wantOpener, wantNothing = false, m.workerNothing
			}
			t.Run(builder.name+"/"+m.mode.name, func(t *testing.T) {
				cfg := builder.build(t, city, m.mode, contractPromptBody)
				if !strings.Contains(cfg.SystemPrompt, contractPromptBody) || cfg.SystemPromptFileFlag != "--append-system-prompt-file" {
					t.Fatalf("system prompt = %q via %q, want the prompt via Claude's flag", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag)
				}
				if cfg.Env[startupPromptDeliveredEnv] != "1" {
					t.Errorf("%s = %q, want 1 so the hook never carries the prompt", startupPromptDeliveredEnv, cfg.Env[startupPromptDeliveredEnv])
				}
				turn := cfg.Nudge
				if cfg.PromptSuffix != "" {
					turn = shellquote.Split(cfg.PromptSuffix)[0]
				}
				if wantNothing {
					if turn != "" {
						t.Errorf("first turn = %q, want nothing typed", abbreviate(turn))
					}
					return
				}
				if got := strings.Contains(turn, contractPromptBody); got == wantOpener {
					t.Errorf("first turn carries the prompt = %v, want %v (turn %q)", got, !wantOpener, abbreviate(turn))
				}
				if wantOpener && !strings.HasSuffix(turn, startupOpenerInstruction) {
					t.Errorf("first turn = %q, want the opener ending in the default instruction", abbreviate(turn))
				}
			})
		}
	}
}

// TestStartupPromptContractSystemPromptIsTheSameAtEveryStart pins that a
// launch's system prompt carries no start time. Two fresh starts of the
// contract city's worker, resolved a minute apart, pass byte-identical system
// prompts with no beacon in them, while each start's first message still
// opens with its own beacon line. A resume of a conversation that began with
// the prompt in its system prompt passes the system prompt the fresh start
// passed.
func TestStartupPromptContractSystemPromptIsTheSameAtEveryStart(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })
	t.Setenv("GC_SESSION", "")

	city := newContractCity(t, contractPromptBody)
	agent := &city.cfg.Agents[0]
	resolveAt := func(at time.Time) TemplateParams {
		t.Helper()
		bp := &agentBuildParams{
			fs:         fsys.OSFS{},
			cityName:   city.cfg.Workspace.Name,
			cityPath:   city.path,
			city:       city.cfg,
			workspace:  &city.cfg.Workspace,
			providers:  city.cfg.Providers,
			lookPath:   func(name string) (string, error) { return name, nil },
			beaconTime: at,
			beadNames:  make(map[string]string),
			stderr:     io.Discard,
		}
		tp, err := resolveTemplate(bp, agent, agent.QualifiedName(), nil)
		if err != nil {
			t.Fatalf("resolveTemplate: %v", err)
		}
		if !strings.HasPrefix(tp.Prompt, tp.Beacon+"\n\n") || !strings.Contains(tp.Prompt, contractPromptBody) {
			t.Fatalf("test setup: startup prompt = %q, want the beacon %q, a blank line and the rendered prompt", abbreviate(tp.Prompt), tp.Beacon)
		}
		return tp
	}
	at := time.Date(2026, 11, 28, 9, 0, 0, 0, time.UTC)
	starts := []struct {
		tp  TemplateParams
		cfg runtime.Config
	}{{tp: resolveAt(at)}, {tp: resolveAt(at.Add(time.Minute))}}
	if starts[0].tp.Beacon == starts[1].tp.Beacon {
		t.Fatalf("test setup: both starts render the beacon %q, want two start times", starts[0].tp.Beacon)
	}
	firstTurn := func(cfg runtime.Config) string {
		if cfg.PromptSuffix != "" {
			return shellquote.Split(cfg.PromptSuffix)[0]
		}
		return cfg.Nudge
	}
	for i := range starts {
		s := &starts[i]
		s.cfg = reconcilerLaunchOf(t, s.tp, launchModes[0])
		if !strings.Contains(s.cfg.SystemPrompt, contractPromptBody) || s.cfg.SystemPromptFileFlag != "--append-system-prompt-file" {
			t.Fatalf("start at %q: system prompt = %q via %q, want the prompt via Claude's flag", s.tp.Beacon, abbreviate(s.cfg.SystemPrompt), s.cfg.SystemPromptFileFlag)
		}
		if strings.Contains(s.cfg.SystemPrompt, s.tp.Beacon) {
			t.Errorf("start at %q: system prompt = %q, want no beacon in it", s.tp.Beacon, abbreviate(s.cfg.SystemPrompt))
		}
		if turn := firstTurn(s.cfg); !strings.HasPrefix(turn, s.tp.Beacon+"\n\n") {
			t.Errorf("start at %q: first message = %q, want the opener, opening with this start's beacon", s.tp.Beacon, abbreviate(turn))
		}
	}
	if starts[0].cfg.SystemPrompt != starts[1].cfg.SystemPrompt {
		t.Errorf("two starts of one template pass different system prompts:\n%q\n%q", abbreviate(starts[0].cfg.SystemPrompt), abbreviate(starts[1].cfg.SystemPrompt))
	}

	later := starts[1]
	resume := reconcilerLaunchOf(t, later.tp, launchMode{name: "resume of a system-prompt conversation", startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"})
	if resume.SystemPrompt != later.cfg.SystemPrompt || resume.SystemPromptFileFlag != "--append-system-prompt-file" {
		t.Errorf("resume system prompt = %q via %q, want the fresh start's %q", abbreviate(resume.SystemPrompt), resume.SystemPromptFileFlag, abbreviate(later.cfg.SystemPrompt))
	}
	if turn := firstTurn(resume); !strings.HasPrefix(turn, later.tp.Beacon+"\n\n") || strings.Contains(turn, contractPromptBody) {
		t.Errorf("resume first message = %q, want the opener alone, opening with the beacon", abbreviate(turn))
	}
}

// TestStartupPromptContractWorkerResumeFollowsTheSessionRuntime pins that the
// CLI and API worker resumes read the runtime the session runs on as its
// session provider is built: GC_SESSION over city.toml's [session] provider.
// On k8s a resume replays the prompt, even into a conversation the record
// names, because no file rides; subprocess, which cannot carry a nudge, gets no
// delivery; tmux over a city.toml runtime passes the file and, the resume
// being a caller's, types nothing.
func TestStartupPromptContractWorkerResumeFollowsTheSessionRuntime(t *testing.T) {
	recorded := launchMode{name: "resume of a system-prompt conversation", startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}
	for _, tc := range []struct {
		name, city, gcSession string
		// wantFile says the launch passes the system prompt file, and wantNone
		// that it delivers nothing; otherwise it replays the prompt.
		wantFile, wantNone bool
	}{
		{name: "k8s that GC_SESSION names over none in city.toml", gcSession: "k8s"},
		{name: "subprocess that GC_SESSION names over none in city.toml", gcSession: "subprocess", wantNone: true},
		{name: "tmux that GC_SESSION names over city.toml's k8s", city: "k8s", gcSession: "tmux", wantFile: true},
	} {
		for _, builder := range launchBuilders[1:] {
			t.Run(builder.name+"/"+tc.name, func(t *testing.T) {
				t.Setenv("GC_SESSION", tc.gcSession)
				city := newContractCity(t, contractPromptBody)
				city.cfg.Session.Provider = tc.city
				cfg := builder.build(t, city, recorded, contractPromptBody)
				marked := cfg.Env[startupPromptDeliveredEnv] == "1"
				switch {
				case tc.wantFile:
					if !strings.Contains(cfg.SystemPrompt, contractPromptBody) || cfg.SystemPromptFileFlag != "--append-system-prompt-file" {
						t.Fatalf("system prompt = %q via %q, want the prompt via Claude's flag", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag)
					}
					if cfg.Nudge != "" || !marked {
						t.Fatalf("nudge = %q, marked %v; want nothing typed, marked delivered", abbreviate(cfg.Nudge), marked)
					}
				case tc.wantNone:
					if cfg.SystemPrompt != "" || cfg.SystemPromptFileFlag != "" || strings.Contains(cfg.Nudge, contractPromptBody) || marked {
						t.Fatalf("launch = system prompt %q via %q, nudge %q, marked %v; want no delivery", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag, abbreviate(cfg.Nudge), marked)
					}
				default:
					if cfg.SystemPrompt != "" || cfg.SystemPromptFileFlag != "" {
						t.Fatalf("system prompt = %q via %q, want none", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag)
					}
					if !strings.Contains(cfg.Nudge, contractPromptBody) || !marked {
						t.Fatalf("nudge = %q, marked %v; want the prompt replayed, marked delivered", abbreviate(cfg.Nudge), marked)
					}
				}
			})
		}
	}
}

// TestStartupPromptContractEmptyPromptDeliversNothing pins the reconciler's
// launch of an empty prompt: no payload, no marker, and the hook stays free to
// carry whatever it carries today.
func TestStartupPromptContractEmptyPromptDeliversNothing(t *testing.T) {
	city := newContractCity(t, "")
	for _, mode := range launchModes {
		t.Run(mode.name, func(t *testing.T) {
			cfg := reconcilerLaunch(t, city, mode, "")
			if cfg.PromptSuffix != "" || cfg.PromptFlag != "" || cfg.Nudge != "" {
				t.Errorf("empty prompt must deliver no payload, got PromptSuffix=%q PromptFlag=%q Nudge=%q", cfg.PromptSuffix, cfg.PromptFlag, cfg.Nudge)
			}
			if v, ok := cfg.Env[startupPromptDeliveredEnv]; ok {
				t.Errorf("empty prompt must not set %s, got %q", startupPromptDeliveredEnv, v)
			}
		})
	}
}

// TestStartupPromptContractAgentWithNoTemplateGetsTheBeaconAlone pins the
// CLI's and the API's launches of an agent with no prompt template. They
// resolve the session's text as the controller does, which composes the
// beacon alone for such an agent (composeStartupPrompt), so a caller's resume
// types the beacon line alone and is marked delivered.
func TestStartupPromptContractAgentWithNoTemplateGetsTheBeaconAlone(t *testing.T) {
	city := newContractCity(t, "")
	for _, builder := range launchBuilders {
		if builder.name == "reconciler" {
			continue
		}
		for _, mode := range launchModes {
			t.Run(builder.name+"/"+mode.name, func(t *testing.T) {
				cfg := builder.build(t, city, mode, "")
				if cfg.PromptSuffix != "" || cfg.PromptFlag != "" || !strings.HasPrefix(cfg.Nudge, "[test-city] worker • ") || strings.Contains(cfg.Nudge, "\n") {
					t.Errorf("launch sends PromptSuffix=%q PromptFlag=%q Nudge=%q, want the beacon line alone typed", cfg.PromptSuffix, cfg.PromptFlag, cfg.Nudge)
				}
				if got := cfg.Env[startupPromptDeliveredEnv]; got != "1" {
					t.Errorf("%s = %q, want 1", startupPromptDeliveredEnv, got)
				}
			})
		}
	}
}

// TestStartupPromptContractEveryLaunchableStateGetsThePrompt pins that the prompt
// is delivered whatever state the session is in when the handle is built,
// including active: an interrupting submit stops a running session and relaunches
// it with the hints the handle was built with (Manager.interruptAndSubmitLocked),
// so skipping live sessions would leave exactly that relaunch hook-only. A closed
// session can never launch and is left alone.
func TestStartupPromptContractEveryLaunchableStateGetsThePrompt(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	cs := city.controllerState()

	for _, tc := range []struct {
		name     string
		state    session.State
		closed   bool
		wantSent bool
	}{
		{name: "active", state: session.StateActive, wantSent: true},
		{name: "asleep", state: session.StateAsleep, wantSent: true},
		{name: "suspended", state: session.StateSuspended, wantSent: true},
		{name: "creating", state: session.StateCreating, wantSent: true},
		{name: "unknown", wantSent: true},
		{name: "closed", closed: true, wantSent: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := city.sessionInfo(launchModes[1])
			info.State = tc.state
			info.Closed = tc.closed
			hints := runtime.Config{WorkDir: city.path, Env: map[string]string{"KEEP": "me"}}

			got, err := cs.PlanSessionLaunch(context.Background(), info, session.PersistedResponse{}, hints)
			if err != nil {
				t.Fatalf("PlanSessionLaunch: %v", err)
			}
			sent := strings.Contains(got.Nudge, contractPromptBody)
			if sent != tc.wantSent {
				t.Errorf("prompt delivered = %v, want %v (Nudge=%q)", sent, tc.wantSent, abbreviate(got.Nudge))
			}
			if !tc.wantSent && (got.Nudge != "" || got.Env[startupPromptDeliveredEnv] != "") {
				t.Errorf("a closed session's hints must be returned unchanged, got Nudge=%q Env=%v", abbreviate(got.Nudge), got.Env)
			}
		})
	}
}

// TestStartupPromptContractRuntimeThatCannotCarryANudgeIsLeftAlone pins that a
// runtime promptDelivery cannot confirm carries a nudge gets no payload and no
// marker: subprocess ignores cfg.Nudge, so a marked launch would suppress the
// hook and lose the prompt. ACP carries the nudge through its own protocol
// whatever the runtime, so it is still delivered.
func TestStartupPromptContractRuntimeThatCannotCarryANudgeIsLeftAlone(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Session.Provider = "subprocess"
	cs := city.controllerState()
	hints := runtime.Config{WorkDir: city.path, Env: map[string]string{"KEEP": "me"}}

	got, err := cs.PlanSessionLaunch(context.Background(), city.sessionInfo(launchModes[1]), session.PersistedResponse{}, hints)
	if err != nil {
		t.Fatalf("PlanSessionLaunch: %v", err)
	}
	if got.Nudge != "" || got.PromptSuffix != "" || got.Env[startupPromptDeliveredEnv] != "" {
		t.Errorf("a runtime that cannot carry a nudge must be left alone, got Nudge=%q PromptSuffix=%q Env=%v", abbreviate(got.Nudge), abbreviate(got.PromptSuffix), got.Env)
	}

	acp := city.sessionInfo(launchModes[1])
	acp.Transport = config.SessionTransportACP
	got, err = cs.PlanSessionLaunch(context.Background(), acp, session.PersistedResponse{}, hints)
	if err != nil {
		t.Fatalf("PlanSessionLaunch (acp): %v", err)
	}
	if !strings.Contains(got.Nudge, contractPromptBody) || got.Env[startupPromptDeliveredEnv] != "1" {
		t.Errorf("an ACP launch carries the prompt through its protocol, got Nudge=%q Env=%v", abbreviate(got.Nudge), got.Env)
	}
}

// TestStartupPromptContractRendersSessionIdentityNotCallerEnvironment pins that
// the prompt is rendered for the session being launched, as the controller's
// resolution of its row renders it. A CLI or API launch runs in an operator's
// shell or the controller, whose GC_* variables name some other agent: gc
// prime reads them because it runs inside the session, a launch must not.
func TestStartupPromptContractRendersSessionIdentityNotCallerEnvironment(t *testing.T) {
	t.Setenv("GC_ALIAS", "ambient/alias")
	t.Setenv("GC_AGENT", "ambient/agent")
	t.Setenv("GC_DIR", "/ambient/dir")
	t.Setenv("GC_RIG", "ambient-rig")
	city := newContractCity(t, "agent={{.AgentName}} dir={{.WorkDir}}")

	for _, tc := range []struct {
		name  string
		alias string
	}{
		{name: "agent name"},
		{name: "with an alias", alias: "test-city/lead"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := city.sessionInfo(launchModes[1])
			info.AgentName = "test-city/worker-7"
			info.Alias = tc.alias
			ctl := launchResolverFor(city.path, city.cfg)(info, time.Now())
			if ctl.Err != nil {
				t.Fatalf("resolving the session: %v", ctl.Err)
			}

			got, err := city.controllerState().PlanSessionLaunch(context.Background(), info, session.PersistedResponse{}, runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("PlanSessionLaunch: %v", err)
			}
			if want := strings.TrimPrefix(ctl.TP.Prompt, ctl.TP.Beacon+"\n\n"); !strings.Contains(want, "dir="+city.path) || !strings.Contains(got.Nudge, want) {
				t.Errorf("nudge = %q, want it to contain the controller's rendering %q", abbreviate(got.Nudge), want)
			}
			if strings.Contains(got.Nudge, "ambient") {
				t.Errorf("the prompt leaked the caller's environment: %q", abbreviate(got.Nudge))
			}
		})
	}
}

// TestStartupPromptContractClientProviderChatGetsNoPersona pins that a client's
// provider chat (a manual session of a provider's implicit agent) is resumed
// with no worker persona and no delivered marker on the CLI and API paths, as
// the SessionStart hook (primeHookClientChat) and the reconciler already treat
// it: the persona tells the session to drain queue work, which ends the client's
// conversation. A manual session aliased as the agent's queue identity is a
// worker its operator created and keeps the prompt.
func TestStartupPromptContractClientProviderChatGetsNoPersona(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Implicit = true
	queueIdentity := agentutil.RoutedToIdentity(&city.cfg.Agents[0])

	for _, tc := range []struct {
		name     string
		alias    string
		wantSent bool
	}{
		{name: "manual chat with an unrelated alias", alias: "my-chat", wantSent: false},
		{name: "manual chat with no alias", wantSent: false},
		{name: "manual session aliased as the queue identity", alias: queueIdentity, wantSent: true},
	} {
		info := city.sessionInfo(launchModes[1])
		info.SessionOrigin = "manual"
		info.Alias = tc.alias
		for _, path := range []struct {
			name  string
			build func(t *testing.T) runtime.Config
		}{
			{name: "CLI worker resume", build: func(t *testing.T) runtime.Config {
				resolved, err := resolvedWorkerRuntimeWithConfig(city.path, city.cfg, info, "")
				if err != nil {
					t.Fatalf("resolvedWorkerRuntimeWithConfig: %v", err)
				}
				if resolved == nil {
					t.Fatal("resolvedWorkerRuntimeWithConfig() = nil")
				}
				return callerResume(t, city.path, city.cfg, info, resolved.Hints)
			}},
			{name: "API worker resume", build: func(t *testing.T) runtime.Config {
				got, err := city.controllerState().PlanSessionLaunch(context.Background(), info, session.PersistedResponse{}, runtime.Config{WorkDir: city.path, Env: map[string]string{"KEEP": "me"}})
				if err != nil {
					t.Fatalf("PlanSessionLaunch: %v", err)
				}
				return got
			}},
		} {
			t.Run(tc.name+"/"+path.name, func(t *testing.T) {
				cfg := path.build(t)
				sent := strings.Contains(cfg.Nudge, contractPromptBody)
				marked := cfg.Env[startupPromptDeliveredEnv] == "1"
				if sent != tc.wantSent || marked != tc.wantSent {
					t.Errorf("prompt delivered = %v, marker = %v, want both %v (Nudge=%q)", sent, marked, tc.wantSent, abbreviate(cfg.Nudge))
				}
			})
		}
	}
}

// TestStartupPromptContractImplicitWorkerResumeGetsSelectedWorkerPrompt is the
// resume half of startupPromptTemplate: a resumed session of an implicit
// provider agent, which carries no prompt_template, gets the core pack's builtin
// worker prompt chosen by formula_v2, and a client's provider chat still gets
// nothing.
func TestStartupPromptContractImplicitWorkerResumeGetsSelectedWorkerPrompt(t *testing.T) {
	for _, tt := range []struct {
		name        string
		formulaV2   bool
		wantHeading string
	}{
		{name: "formula_v2 default", formulaV2: true, wantHeading: "# Graph Worker"},
		{name: "formula_v2 false", formulaV2: false, wantHeading: "# Pool Worker"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cfg, bp := coreComposedProviderCity(t)
			cfg.Daemon.FormulaV2 = &tt.formulaV2
			agent := findAgentByTemplate(cfg, "claude")
			if agent == nil || !agent.Implicit || agent.PromptTemplate != "" {
				t.Fatalf("implicit claude agent = %+v, want an implicit agent that carries no prompt_template", agent)
			}
			resume := func(info session.Info) runtime.Config {
				t.Helper()
				info.Template = "claude"
				info.WorkDir = bp.cityPath
				info.SessionKey = "warm"
				info.StartedConfigHash = "cfg"
				return callerResume(t, bp.cityPath, cfg, info, runtime.Config{WorkDir: bp.cityPath, Env: map[string]string{}})
			}

			worker := resume(session.Info{ID: "gc-worker", SessionOrigin: "ephemeral", PoolManaged: true, PoolSlot: "1"})
			if !strings.Contains(worker.Nudge, tt.wantHeading) || worker.Env[startupPromptDeliveredEnv] != "1" {
				t.Errorf("resumed worker: want %q in the nudge and the delivered marker, got marker=%q nudge=%q",
					tt.wantHeading, worker.Env[startupPromptDeliveredEnv], abbreviate(worker.Nudge))
			}

			chat := resume(session.Info{ID: "gc-chat", SessionOrigin: "manual", Alias: "my-chat"})
			if chat.Nudge != "" || chat.Env[startupPromptDeliveredEnv] != "" {
				t.Errorf("a client's provider chat must get no startup prompt on resume, got marker=%q nudge=%q",
					chat.Env[startupPromptDeliveredEnv], abbreviate(chat.Nudge))
			}
		})
	}
}

// TestBuildPrimeContextForReadsSessionIdentityFromTheEnvironment pins the
// environment contract of gc prime, which runs inside the session it renders for:
// the identity comes from GC_ALIAS, GC_AGENT, GC_DIR, GC_RIG, GC_RIG_ROOT and
// GC_BRANCH, GC_ALIAS wins over GC_AGENT, and the configured rig fills in for a
// missing GC_RIG_ROOT. The worker resolvers supply the same identity explicitly,
// so this is the other half of the contract above.
func TestBuildPrimeContextForReadsSessionIdentityFromTheEnvironment(t *testing.T) {
	type identity struct{ agentName, workDir, rigName, rigRoot, branch string }
	agent := &config.Agent{Name: "polecat", Dir: "demo"}
	rigs := []config.Rig{{Name: "demo", Path: "/repos/demo", Prefix: "dm", DefaultBranch: "trunk"}}

	for _, tc := range []struct {
		name string
		env  map[string]string
		want identity
	}{
		{
			name: "every variable lands in the context and the alias wins over the agent",
			env: map[string]string{
				"GC_ALIAS": "demo/polecat-7", "GC_AGENT": "demo/polecat", "GC_DIR": "/session/workdir",
				"GC_RIG": "demo", "GC_RIG_ROOT": "/session/rig", "GC_BRANCH": "builder/ga-1",
			},
			want: identity{agentName: "demo/polecat-7", workDir: "/session/workdir", rigName: "demo", rigRoot: "/session/rig", branch: "builder/ga-1"},
		},
		{
			name: "the agent names the session without an alias and the configured rig fills in the root",
			env: map[string]string{
				"GC_ALIAS": "", "GC_AGENT": "demo/polecat", "GC_DIR": "",
				"GC_RIG": "demo", "GC_RIG_ROOT": "", "GC_BRANCH": "",
			},
			want: identity{agentName: "demo/polecat", rigName: "demo", rigRoot: "/repos/demo"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for key, value := range tc.env {
				t.Setenv(key, value)
			}
			ctx := buildPrimeContextFor(t.TempDir(), "test-city", agent, rigs, config.QueryTopology{}, nil)
			got := identity{ctx.AgentName, ctx.WorkDir, ctx.RigName, ctx.RigRoot, ctx.Branch}
			if got != tc.want {
				t.Errorf("identity = %+v, want %+v", got, tc.want)
			}
		})
	}
}

// TestStartupPromptContractNothingToDeliverLeavesHintsAlone pins the guards that
// return the hints unchanged: no loaded config, and a session whose template is
// not a configured agent (a provider-only or synthetic session).
func TestStartupPromptContractNothingToDeliverLeavesHintsAlone(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	hints := runtime.Config{WorkDir: city.path, Env: map[string]string{"KEEP": "me"}}

	noConfig := &controllerState{cityPath: city.path}
	if got, err := noConfig.PlanSessionLaunch(context.Background(), city.sessionInfo(launchModes[1]), session.PersistedResponse{}, hints); err != nil || got.Nudge != "" || got.Env[startupPromptDeliveredEnv] != "" {
		t.Errorf("no config: got Nudge=%q Env=%v err=%v, want hints unchanged", abbreviate(got.Nudge), got.Env, err)
	}

	info := city.sessionInfo(launchModes[1])
	info.Template = "not-a-configured-agent"
	if got, err := city.controllerState().PlanSessionLaunch(context.Background(), info, session.PersistedResponse{}, hints); err != nil || got.Nudge != "" || got.Env[startupPromptDeliveredEnv] != "" {
		t.Errorf("unknown template: got Nudge=%q Env=%v err=%v, want hints unchanged", abbreviate(got.Nudge), got.Env, err)
	}
}

// TestStartupPromptContractWorkerResumeLeavesCallerEnvUntouched pins that the
// resolver's session env map is never mutated: the API resolver hands the same
// map to both the worker's session env and its launch hints.
func TestStartupPromptContractWorkerResumeLeavesCallerEnvUntouched(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	cs := city.controllerState()
	shared := map[string]string{"KEEP": "me"}
	hints := runtime.Config{WorkDir: city.path, Env: shared}

	got, err := cs.PlanSessionLaunch(context.Background(), city.sessionInfo(launchModes[1]), session.PersistedResponse{}, hints)
	if err != nil {
		t.Fatalf("PlanSessionLaunch: %v", err)
	}
	if got.Env[startupPromptDeliveredEnv] != "1" {
		t.Fatalf("returned hints must carry the marker, got %v", got.Env)
	}
	if _, leaked := shared[startupPromptDeliveredEnv]; leaked {
		t.Errorf("PlanSessionLaunch mutated the caller's env map: %v", shared)
	}
}

// TestStartupPromptAPIWorkerResumeOfLargePromptSuppressesTheHookPrompt is the
// regression for the a7e50450 shape (ga-4k4zfk): an API session.submit that
// cold-starts a stopped session whose startup prompt is about 90 KB. The launch
// must carry the whole prompt in the nudge and set the marker so that
// `gc prime --hook` blanks its prompt instead of inlining 90 KB into a hook
// payload the provider truncates after about 10,000 characters.
func TestStartupPromptAPIWorkerResumeOfLargePromptSuppressesTheHookPrompt(t *testing.T) {
	body := repeatToBytes("Step: read the bead, claim it, and report back with evidence.\n", 90_000)
	city := newContractCity(t, body)
	cfg := apiWorkerResumeLaunch(t, city, launchModes[1], body)

	if !strings.Contains(cfg.Nudge, strings.TrimSpace(body)) {
		t.Fatalf("nudge carries %d bytes, want the whole ~90 KB prompt", len(cfg.Nudge))
	}
	if cfg.PromptSuffix != "" {
		t.Errorf("a 90 KB prompt must not ride in argv (E2BIG), got a %d byte PromptSuffix", len(cfg.PromptSuffix))
	}

	t.Setenv(startupPromptDeliveredEnv, cfg.Env[startupPromptDeliveredEnv])
	t.Setenv(managedSessionHookEnv, "1")
	if !managedSessionHookPromptAlreadyDelivered(primeHookContext{HookEventName: "SessionStart"}) {
		t.Errorf("the launch env must make the SessionStart hook suppress its prompt (marker=%q)", cfg.Env[startupPromptDeliveredEnv])
	}
}
