package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/session/sessiontest"
	"github.com/gastownhall/gascity/internal/shellquote"
	workdirutil "github.com/gastownhall/gascity/internal/workdir"
	"github.com/gastownhall/gascity/internal/worker"
)

// launchHintsCity is the contract city whose worker has nudge. With
// normalPrompt its provider declares no system prompt flag, so every launch
// sends the prompt as a message.
func launchHintsCity(t *testing.T, nudge string, normalPrompt bool) contractCity {
	t.Helper()
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = nudge
	if normalPrompt {
		spec := city.cfg.Providers["claude"]
		off := ""
		spec.SystemPromptFileFlag = &off
		city.cfg.Providers["claude"] = spec
		resolved, err := config.ResolveProvider(&city.cfg.Agents[0], &city.cfg.Workspace, city.cfg.Providers, func(name string) (string, error) { return name, nil })
		if err != nil {
			t.Fatalf("ResolveProvider: %v", err)
		}
		if resolved.SystemPromptFileFlag != "" {
			t.Fatalf("test setup: the provider passes the system prompt with %q, want no flag", resolved.SystemPromptFileFlag)
		}
		city.resolved = resolved
	}
	return city
}

// launchPlanner is the launch planner of the city's CLI and API starts, its
// templates resolved as launchResolverFor resolves them and its beacons
// stamped at.
func (c contractCity) launchPlanner(at time.Time) startupPromptCity {
	return startupPromptCity{path: c.path, cfg: c.cfg, resolve: launchResolverFor(c.path, c.cfg), now: func() time.Time { return at }}
}

// firstMessage is the first message a launch hands its agent: the prompt in
// its argv where it passes one, and otherwise the text typed after it.
func firstMessage(cfg runtime.Config) string {
	if cfg.PromptSuffix != "" {
		return shellquote.Split(cfg.PromptSuffix)[0]
	}
	return cfg.Nudge
}

// TestLaunchHintsSendTheOpeningTextByTheRule pins the session Manager's
// launch hook for the CLI's and the API's starts. The hints a handle is built
// with carry no startup text. At the launch the hook plans the start as the
// controller plans its own: a launch that begins a conversation gets the
// opening text, and a resume gets it when work waits for the session or the
// work read fails, and nothing more otherwise. A conversation that began with
// the prompt in its system prompt gets the opener alone; a resume that
// replays the prompt, the beacon its first line, gets the nudge after it.
// Every launch passes the controller's system prompt.
func TestLaunchHintsSendTheOpeningTextByTheRule(t *testing.T) {
	city := launchHintsCity(t, "Claim {{.SessionID}} as {{.Session}}.", false)
	at := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	const opening = "Claim gc-7 as worker-gc-7."
	recorded := launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}
	replayed := launchMode{startedHash: "cfg", sessionKey: "warm"}
	noWork := func(session.Info) (bool, error) { return false, nil }
	work := func(session.Info) (bool, error) { return true, nil }
	unread := func(session.Info) (bool, error) { return false, errors.New("the work store did not answer") }
	opener := func(t *testing.T, got runtime.Config) {
		t.Helper()
		if first := firstMessage(got); !strings.HasPrefix(first, "[test-city] worker") || !strings.HasSuffix(first, "\n\n"+opening) || strings.Contains(first, contractPromptBody) {
			t.Errorf("first message = %q, want the beacon, a blank line, then %q, with no copy of the prompt", first, opening)
		}
	}
	for _, tc := range []struct {
		name   string
		mode   launchMode
		begins bool
		probe  openWorkProbe
		check  func(t *testing.T, got runtime.Config, replay string)
	}{
		{name: "no work waits for a recorded conversation", mode: recorded, probe: noWork, check: func(t *testing.T, got runtime.Config, _ string) {
			if first := firstMessage(got); first != "" {
				t.Errorf("first message = %q, want nothing typed", first)
			}
		}},
		{name: "work waits for a recorded conversation", mode: recorded, probe: work, check: func(t *testing.T, got runtime.Config, _ string) { opener(t, got) }},
		{name: "a work read that fails", mode: recorded, probe: unread, check: func(t *testing.T, got runtime.Config, _ string) { opener(t, got) }},
		{name: "no work waits for a replayed conversation", mode: replayed, probe: noWork, check: func(t *testing.T, got runtime.Config, replay string) {
			if got.Nudge != replay || !strings.HasPrefix(got.Nudge, "[test-city] worker") || !strings.Contains(got.Nudge, contractPromptBody) || strings.Contains(got.Nudge, "Claim ") {
				t.Errorf("first message = %q, want the replayed prompt alone, the beacon its first line (%q)", got.Nudge, replay)
			}
		}},
		{name: "work waits for a replayed conversation", mode: replayed, probe: work, check: func(t *testing.T, got runtime.Config, replay string) {
			if want := replay + startupPromptNudgeSeparator + opening; got.Nudge != want {
				t.Errorf("first message = %q, want the replayed prompt, then the opening text (%q)", got.Nudge, want)
			}
		}},
		{name: "a new conversation with no work", mode: launchMode{sessionKey: "new"}, begins: true, probe: noWork, check: func(t *testing.T, got runtime.Config, _ string) { opener(t, got) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := city.sessionInfo(tc.mode)
			info.ID, info.SessionName, info.SessionNameMetadata = "gc-7", "worker-gc-7", "worker-gc-7"
			// The controller's resolution of the same session, for the text
			// a replay carries and the system prompt every launch passes.
			ctl := launchResolverFor(city.path, city.cfg)(info, at)
			if ctl.Err != nil {
				t.Fatalf("resolving the session: %v", ctl.Err)
			}
			replay := restartPromptNudge(ctl.TP.Prompt, "")
			got, err := city.launchPlanner(at).launchHints(tc.probe)(context.Background(), info, session.PersistedResponse{}, runtime.Config{WorkDir: city.path, BeginsConversation: tc.begins})
			if err != nil {
				t.Fatalf("launchHints: %v", err)
			}
			tc.check(t, got, replay)
			if want := launchStartupPromptSource(ctl.TP, info).systemPrompt(); got.SystemPrompt != want || got.SystemPromptFileFlag != city.resolved.SystemPromptFileFlag || !strings.Contains(want, contractPromptBody) {
				t.Errorf("system prompt = %q via %q, want the controller's %q via %q", abbreviate(got.SystemPrompt), got.SystemPromptFileFlag, abbreviate(want), city.resolved.SystemPromptFileFlag)
			}
		})
	}
}

// TestLaunchHintsRefuseANudgeThatFailsToRender pins that a launch of a
// session whose nudge fails to render is refused, naming the agent and the
// field, whether or not it owes the opening text: the controller's
// resolution of the session, which the launch resolves its text through,
// refuses the controller's own start of it the same way.
func TestLaunchHintsRefuseANudgeThatFailsToRender(t *testing.T) {
	city := launchHintsCity(t, "You hold {{.Bead}}.", false)
	info := city.sessionInfo(launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"})
	info.ID, info.SessionName, info.SessionNameMetadata = "gc-7", "worker-gc-7", "worker-gc-7"
	hooks := city.launchPlanner(time.Now())
	for _, waits := range []bool{false, true} {
		_, err := hooks.launchHints(func(session.Info) (bool, error) { return waits, nil })(context.Background(), info, session.PersistedResponse{}, runtime.Config{})
		if err == nil || !strings.Contains(err.Error(), `agent "worker"`) || !strings.Contains(err.Error(), "nudge") {
			t.Fatalf("launchHints with work waiting %t = %v, want an error naming the agent and its nudge", waits, err)
		}
	}
}

// TestLaunchHintsLeaveAClientChatAlone pins that the hook adds nothing to
// the launch of a session it delivers no startup text to, such as a client's
// provider chat, which no start path gives a worker persona.
func TestLaunchHintsLeaveAClientChatAlone(t *testing.T) {
	city := launchHintsCity(t, "Claim your work.", false)
	city.cfg.Agents[0].Implicit = true
	info := city.sessionInfo(launchMode{})
	info.ID, info.SessionOrigin, info.Alias = "gc-7", "manual", "someone-else"
	if !isClientProviderChat(&city.cfg.Agents[0], info.SessionOrigin, info.Alias) {
		t.Fatal("the session is not a client's provider chat")
	}
	got, err := city.launchPlanner(time.Now()).launchHints(func(session.Info) (bool, error) { return true, nil })(context.Background(), info, session.PersistedResponse{}, runtime.Config{BeginsConversation: true})
	if err != nil || firstMessage(got) != "" {
		t.Errorf("client chat's launch = %q, %v; want nothing typed", firstMessage(got), err)
	}
}

// TestCLILaunchHintsOpenTheirWorkLegsOnlyToReadWork pins the CLI's launch
// hook (cliLaunchHints), which every CLI worker factory carries. Building it
// opens no store, and neither does a launch that begins a conversation, which
// owes the opening text whatever work waits. A resume opens the work legs
// (cliLaunchWorkLegs) and reads the session's work over them: no work sends
// nothing, and work routed to the session sends the opening text. Legs that
// do not open count as work.
func TestCLILaunchHintsOpenTheirWorkLegsOnlyToReadWork(t *testing.T) {
	city := launchHintsCity(t, "Claim {{.SessionID}} as {{.Session}}.", false)
	const opening = "Claim gc-7 as worker-gc-7."
	store := beads.NewMemStore()
	var opens int
	var openErr error
	prev := cliLaunchWorkLegs
	t.Cleanup(func() { cliLaunchWorkLegs = prev })
	cliLaunchWorkLegs = func(cityPath string, cfg *config.City) (WorkLegs, error) {
		opens++
		if openErr != nil {
			return WorkLegs{}, openErr
		}
		return testWorkLegs(cityPath, cfg, store, nil), nil
	}

	hook := cliLaunchHints(city.path, city.cfg, launchResolverFor(city.path, city.cfg))
	if opens != 0 {
		t.Fatalf("building the hook opened the work legs %d times, want none", opens)
	}
	// launch returns the first message the hook settles for a caller's start
	// of the session in mode, marked as beginning a conversation with begins.
	launch := func(t *testing.T, mode launchMode, begins bool) string {
		t.Helper()
		info := city.sessionInfo(mode)
		info.ID, info.SessionName, info.SessionNameMetadata = "gc-7", "worker-gc-7", "worker-gc-7"
		got, err := hook(context.Background(), info, session.PersistedResponse{}, runtime.Config{WorkDir: city.path, BeginsConversation: begins})
		if err != nil {
			t.Fatalf("hook: %v", err)
		}
		return firstMessage(got)
	}
	opener := func(t *testing.T, got string) {
		t.Helper()
		if !strings.HasPrefix(got, "[test-city] worker") || !strings.HasSuffix(got, "\n\n"+opening) || strings.Contains(got, contractPromptBody) {
			t.Errorf("first message = %q, want the beacon, a blank line, then %q", got, opening)
		}
	}
	recorded := launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}

	opener(t, launch(t, launchMode{sessionKey: "new"}, true))
	if opens != 0 {
		t.Fatalf("a new conversation's launch opened the work legs %d times, want none", opens)
	}
	if got := launch(t, recorded, false); got != "" {
		t.Errorf("first message with no work = %q, want nothing typed", got)
	}
	openErr = errors.New("the city's store did not open")
	opener(t, launch(t, recorded, false))
	openErr = nil
	if _, err := store.Create(beads.Bead{Title: "routed task", Type: "task", Assignee: "gc-7"}); err != nil {
		t.Fatalf("Create(task): %v", err)
	}
	opener(t, launch(t, recorded, false))
	if opens != 3 {
		t.Errorf("three resumes opened the work legs %d times, want once each", opens)
	}
}

// TestCLILaunchWorkLegsRefuseARigStoreThatDoesNotOpen pins that the CLI's
// work read fails when a rig store does not open (openCLILaunchWorkLegs), so
// the session Manager's start counts it as a failed read and sends the
// opening text, and that its error names the rig.
func TestCLILaunchWorkLegsRefuseARigStoreThatDoesNotOpen(t *testing.T) {
	cityDir := newReadyCityWithBrokenRig(t)
	cfg, err := loadCityConfig(cityDir, io.Discard)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	if _, err := openCLILaunchWorkLegs(cityDir, cfg); err == nil || !strings.Contains(err.Error(), fmt.Sprintf("%q", readyBrokenRigName)) {
		t.Fatalf("openCLILaunchWorkLegs = %v, want an error naming rig %q", err, readyBrokenRigName)
	}
}

// startupDeathOnceProvider reports the first Start after arming as a death at
// startup, as a resume of a key the provider no longer has does.
type startupDeathOnceProvider struct {
	*runtime.Fake
	armed bool
}

func (p *startupDeathOnceProvider) Start(ctx context.Context, name string, cfg runtime.Config) error {
	if p.armed {
		p.armed = false
		return fmt.Errorf("%w: session %q", runtime.ErrSessionDiedDuringStartup, name)
	}
	return p.Fake.Start(ctx, name, cfg)
}

// launchHintsManager is a session Manager over a new store whose own starts
// the city's launch hook settles, reading work through probe, with beacons
// stamped at.
func launchHintsManager(t *testing.T, city contractCity, sp runtime.Provider, probe openWorkProbe, at time.Time) (*session.Manager, beads.Store) {
	t.Helper()
	store := beads.NewMemStore()
	hook := city.launchPlanner(at).launchHints(probe)
	return session.NewManagerWithOptions(beadstest.Sessions(store), sp, session.WithCityPath(city.path),
		session.WithLaunchHints(hook), session.WithStaleKeyDetectionWaiter(immediateSessionStaleKeyDetectionWaiter)), store
}

// suspendedWorker is a seat of the city's worker pool, created by mgr and
// suspended, with meta written to its row first; KEY in a value stands for
// the session key the create minted.
func suspendedWorker(t *testing.T, city contractCity, mgr *session.Manager, store beads.Store, meta map[string]string) session.Info {
	t.Helper()
	created, err := mgr.CreateSession(context.Background(), session.CreateOptions{
		Template: "worker",
		Command:  "claude",
		WorkDir:  city.path,
		Provider: "claude",
		Resume:   session.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
		// A pool worker's conversation is relaunched fresh when its resume
		// fails; a committed manual one is kept instead.
		ExtraMeta: map[string]string{"session_origin": "ephemeral", "pool_managed": "true", "pool_slot": "1"},
	})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	for k, v := range meta {
		if err := store.SetMetadata(created.ID, k, strings.ReplaceAll(v, "KEY", created.SessionKey)); err != nil {
			t.Fatalf("SetMetadata(%s): %v", k, err)
		}
	}
	if err := mgr.Suspend(context.Background(), testOperatorIn(t, city.path), created.ID, false); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	info, err := mgr.Get(created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	return info
}

// controllerResolution is the controller's resolution of the session row
// info with its beacon stamped at: the row resolved as the reconciler
// resolves the rows it starts (newTemplateResolver), over the controller's
// build params for the city.
func controllerResolution(t *testing.T, city contractCity, info session.Info, at time.Time) TemplateParams {
	t.Helper()
	res := newTemplateResolver(newAgentBuildParams(loadedCityName(city.cfg, city.path), city.path, city.cfg, nil, at, nil, io.Discard)).ResolveAt(info, at)
	if res.Err != nil {
		t.Fatalf("the controller's resolution of session %s: %v", info.ID, res.Err)
	}
	return res.TP
}

// startsOf is the config of each Start of name among calls, in order, and
// the index of the first call after the last of them that sends message.
func startsOf(calls []runtime.Call, name, message string) ([]runtime.Config, int) {
	var starts []runtime.Config
	last, messageAt := -1, -1
	for i, call := range calls {
		if call.Method == "Start" && call.Name == name {
			starts = append(starts, call.Config)
			last = i
		}
	}
	for i := last + 1; message != "" && i < len(calls); i++ {
		if calls[i].Method == "Nudge" && calls[i].Name == name && calls[i].Message == message {
			messageAt = i
			break
		}
	}
	return starts, messageAt
}

// launchText is what a launch sends at its start: its argv prompt, the text
// typed after it, its system prompt and flag, and its delivered marker.
type launchText struct {
	PromptSuffix, PromptFlag, Nudge, SystemPrompt, SystemPromptFileFlag, Delivered string
}

func launchTextOf(cfg runtime.Config) launchText {
	return launchText{cfg.PromptSuffix, cfg.PromptFlag, cfg.Nudge, cfg.SystemPrompt, cfg.SystemPromptFileFlag, cfg.Env[startupPromptDeliveredEnv]}
}

// TestManagerStartsSendWhatTheControllerSends pins the session Manager's own
// starts against the controller's starts of the same session row, on each
// channel: the system-prompt channel of a provider with a system prompt flag,
// and the normal-prompt channel of one without. A new conversation the
// Manager begins, whether the start begins it or the stale-key recovery
// relaunches into it after a resume dies, sends exactly what the controller's
// fresh start of the session sends, and a message the caller sent follows it. On the system-prompt channel the
// conversation is recorded as carrying the prompt, so a later caller wake with
// no work waiting types nothing; on the normal-prompt channel that wake
// replays the static text alone, the beacon its first line. A resume with
// work waiting sends exactly what the controller's resume of the same
// conversation sends. The start's handle marks a beginning conversation
// (runtime.Config.BeginsConversation), which internal/worker pins.
func TestManagerStartsSendWhatTheControllerSends(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })
	t.Setenv("GC_SESSION", "")
	at := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	const nudge = "Claim your assigned work."
	noWork := func(session.Info) (bool, error) { return false, nil }
	work := func(session.Info) (bool, error) { return true, nil }

	for _, channel := range []struct {
		name   string
		normal bool
	}{{name: "system-prompt channel"}, {name: "normal-prompt channel", normal: true}} {
		city := launchHintsCity(t, nudge, channel.normal)
		// controllerFresh is what the controller's fresh start of the row
		// info sends.
		controllerFresh := func(t *testing.T, info session.Info) launchText {
			t.Helper()
			tp := controllerResolution(t, city, info, at)
			fresh := reconcilerLaunchOf(t, tp, launchModes[0])
			if first := firstMessage(fresh); !strings.HasPrefix(first, tp.Beacon) || !strings.Contains(first+fresh.Nudge, nudge) {
				t.Fatalf("test setup: the controller's fresh start sends %q, then %q; want the beacon first and the nudge", first, fresh.Nudge)
			}
			if channel.normal != (fresh.SystemPromptFileFlag == "") {
				t.Fatalf("test setup: the controller's fresh start passes the system prompt with %q", fresh.SystemPromptFileFlag)
			}
			return launchTextOf(fresh)
		}
		committed := map[string]string{"started_config_hash": "cfg"}
		if !channel.normal {
			committed[session.SystemPromptSessionKeyMetadataKey] = "KEY"
		}

		// laterWake checks a caller's wake with no work waiting of the
		// conversation the start left on the session's row.
		laterWake := func(t *testing.T, mgr *session.Manager, sp *runtime.Fake, id string) {
			t.Helper()
			info, err := mgr.Get(id)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if info.SessionKey == "" || info.SystemPromptCarriesPrompt() == channel.normal {
				t.Fatalf("row records session key %q, prompt in its system prompt %t; want a key, and %t", info.SessionKey, info.SystemPromptCarriesPrompt(), !channel.normal)
			}
			if err := mgr.Suspend(context.Background(), testOperatorIn(t, city.path), id, false); err != nil {
				t.Fatalf("Suspend: %v", err)
			}
			if info, err = mgr.Get(id); err != nil {
				t.Fatalf("Get: %v", err)
			}
			caller := runtime.Config{WorkDir: city.path}
			sp.Calls = nil
			if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), id, "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("later wake: %v", err)
			}
			starts, _ := startsOf(sp.Calls, info.SessionName, "")
			if len(starts) != 1 {
				t.Fatalf("later wake launched %d times, want once", len(starts))
			}
			first := firstMessage(starts[0])
			beacon := controllerResolution(t, city, info, at).Beacon
			switch {
			case !channel.normal && first != "":
				t.Errorf("later wake's first message = %q, want nothing typed", first)
			case channel.normal && (!strings.HasPrefix(first, beacon+"\n\n") || !strings.Contains(first, contractPromptBody) || strings.Contains(first, nudge)):
				t.Errorf("later wake's first message = %q, want the static text alone, the beacon %q its first line", first, beacon)
			}
		}

		t.Run(channel.name+", a new conversation the Manager begins", func(t *testing.T) {
			sp := runtime.NewFake()
			mgr, store := launchHintsManager(t, city, sp, noWork, at)
			info := suspendedWorker(t, city, mgr, store, map[string]string{"session_key": ""})
			caller := runtime.Config{WorkDir: city.path}
			caller.BeginsConversation = true
			sp.Calls = nil
			if _, err := mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, "hello", "claude", caller); err != nil {
				t.Fatalf("Send: %v", err)
			}
			starts, messageAt := startsOf(sp.Calls, info.SessionName, "hello")
			if len(starts) != 1 {
				t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
			}
			if got, want := launchTextOf(starts[0]), controllerFresh(t, info); got != want {
				t.Errorf("launch sends %+v, want the controller's fresh start's %+v", got, want)
			}
			if messageAt < 0 {
				t.Errorf("calls = %#v, want the message after the launch", sp.Calls)
			}
			laterWake(t, mgr, sp, info.ID)
		})

		t.Run(channel.name+", the stale-key relaunch", func(t *testing.T) {
			sp := &startupDeathOnceProvider{Fake: runtime.NewFake()}
			mgr, store := launchHintsManager(t, city, sp, noWork, at)
			info := suspendedWorker(t, city, mgr, store, committed)
			caller := runtime.Config{WorkDir: city.path}
			sp.Calls = nil
			sp.armed = true
			if _, err := mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, "hello", "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("Send: %v", err)
			}
			starts, messageAt := startsOf(sp.Calls, info.SessionName, "hello")
			if len(starts) != 1 {
				t.Fatalf("calls = %#v, want the relaunch's Start of %s", sp.Calls, info.SessionName)
			}
			if got, want := launchTextOf(starts[0]), controllerFresh(t, info); got != want {
				t.Errorf("relaunch sends %+v, want the controller's fresh start's %+v", got, want)
			}
			if messageAt < 0 {
				t.Errorf("calls = %#v, want the message after the relaunch", sp.Calls)
			}
			laterWake(t, mgr, sp.Fake, info.ID)
		})

		t.Run(channel.name+", a resume with work waiting", func(t *testing.T) {
			sp := runtime.NewFake()
			mgr, store := launchHintsManager(t, city, sp, work, at)
			info := suspendedWorker(t, city, mgr, store, committed)
			mode := launchMode{startedHash: "cfg", sessionKey: "warm"}
			if !channel.normal {
				mode.systemPromptKey = "warm"
			}
			controllerResume := launchTextOf(reconcilerLaunchOf(t, controllerResolution(t, city, info, at), mode))
			caller := runtime.Config{WorkDir: city.path}
			sp.Calls = nil
			if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), info.ID, "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("Attach: %v", err)
			}
			starts, _ := startsOf(sp.Calls, info.SessionName, "")
			if len(starts) != 1 {
				t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
			}
			if got := launchTextOf(starts[0]); got != controllerResume {
				t.Errorf("resume sends %+v, want the controller's resume's %+v", got, controllerResume)
			}
		})
	}
}

// TestManagerSubmitSendsTheOpeningTextBeforeTheMessageWhenWorkWaits pins a
// caller's submit to a sleeping session through the session Manager with the
// city's launch hook, on a conversation recorded as carrying the prompt: with
// work waiting the launch sends the opening text and the message follows it,
// and with none the launch types nothing and the message is all it sends.
func TestManagerSubmitSendsTheOpeningTextBeforeTheMessageWhenWorkWaits(t *testing.T) {
	city := launchHintsCity(t, "Claim your assigned work.", false)
	at := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	for _, waits := range []bool{true, false} {
		t.Run(fmt.Sprintf("work waits: %t", waits), func(t *testing.T) {
			sp := runtime.NewFake()
			mgr, store := launchHintsManager(t, city, sp, func(session.Info) (bool, error) { return waits, nil }, at)
			info := suspendedWorker(t, city, mgr, store, map[string]string{"started_config_hash": "cfg", session.SystemPromptSessionKeyMetadataKey: "KEY"})
			caller := runtime.Config{WorkDir: city.path}
			sp.Calls = nil
			if _, err := mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, "hello", "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("Send: %v", err)
			}
			starts, messageAt := startsOf(sp.Calls, info.SessionName, "hello")
			if len(starts) != 1 || messageAt < 0 {
				t.Fatalf("calls = %#v, want one Start of %s and the message after it", sp.Calls, info.SessionName)
			}
			want := ""
			if waits {
				want = controllerResolution(t, city, info, at).Beacon + "\n\nClaim your assigned work."
			}
			if first := firstMessage(starts[0]); first != want {
				t.Errorf("launch's first message = %q, want %q", first, want)
			}
		})
	}
}

// TestCLIAttachSendsTheOpeningTextWhenWorkWaits pins an attach made by a CLI
// command, with no controller to ask: the session Manager's start reads the
// session's work through the CLI's own work legs (cliLaunchHints), and work
// assigned to the session sends the opening text.
func TestCLIAttachSendsTheOpeningTextWhenWorkWaits(t *testing.T) {
	city := launchHintsCity(t, "Claim your assigned work.", false)
	legs := beads.NewMemStore()
	prev := cliLaunchWorkLegs
	t.Cleanup(func() { cliLaunchWorkLegs = prev })
	cliLaunchWorkLegs = func(cityPath string, cfg *config.City) (WorkLegs, error) {
		return testWorkLegs(cityPath, cfg, legs, nil), nil
	}
	store := beads.NewMemStore()
	sp := runtime.NewFake()
	mgr := session.NewManagerWithOptions(beadstest.Sessions(store), sp, session.WithCityPath(city.path),
		session.WithLaunchHints(cliLaunchHints(city.path, city.cfg, launchResolverFor(city.path, city.cfg))), session.WithStaleKeyDetectionWaiter(immediateSessionStaleKeyDetectionWaiter))
	info := suspendedWorker(t, city, mgr, store, map[string]string{"started_config_hash": "cfg", session.SystemPromptSessionKeyMetadataKey: "KEY"})
	if _, err := legs.Create(beads.Bead{Title: "routed task", Type: "task", Assignee: info.ID}); err != nil {
		t.Fatalf("Create(task): %v", err)
	}
	caller := runtime.Config{WorkDir: city.path}
	sp.Calls = nil
	if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), info.ID, "claude --resume "+info.SessionKey, caller); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	starts, _ := startsOf(sp.Calls, info.SessionName, "")
	if len(starts) != 1 {
		t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
	}
	// The attach stamps its beacon with its own clock; the identity before
	// the stamp is the controller's.
	identity, _, _ := strings.Cut(controllerResolution(t, city, info, time.Now()).Beacon, " • ")
	if first := firstMessage(starts[0]); !strings.HasPrefix(first, identity+" • ") || !strings.HasSuffix(first, "\n\nClaim your assigned work.") {
		t.Errorf("attach's first message = %q, want the beacon of %q, a blank line, then the nudge", first, identity)
	}
}

// skillsAppendixHeading opens the assigned-skills appendix the controller's
// prompt carries for a role with assigned skills
// (buildAssignedSkillsPromptFragment).
const skillsAppendixHeading = "## Skills available to this session"

// withAssignedSkill gives the city a skill catalog holding one skill, which
// its worker, whose provider has a skills sink, is assigned by default, so
// the controller's prompt for the worker carries the assigned-skills
// appendix.
func withAssignedSkill(t *testing.T, city contractCity) contractCity {
	t.Helper()
	dir := filepath.Join(city.path, "skills", "plan")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "SKILL.md"), []byte("---\nname: plan\ndescription: Plan the work\n---\nbody\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	city.cfg.PackSkillsDir = filepath.Join(city.path, "skills")
	return city
}

// carriedPrompt is where a launch carries its prompt on the channel: the
// system prompt on the system-prompt channel, and the first message on the
// normal-prompt channel.
func carriedPrompt(cfg runtime.Config, normal bool) string {
	if normal {
		return firstMessage(cfg)
	}
	return cfg.SystemPrompt
}

// TestManagerStartsOfARoleWithSkillsSendTheControllersPrompt pins the session
// Manager's starts of a role with assigned skills against the controller's
// starts of the same session row, on each channel. The controller's prompt
// carries the assigned-skills appendix, and the Manager's start of a new
// conversation, and its resume with work waiting, send exactly what the
// controller's start sends: the appendix in the system prompt on the
// system-prompt channel, and in the typed prompt on the normal-prompt
// channel.
func TestManagerStartsOfARoleWithSkillsSendTheControllersPrompt(t *testing.T) {
	stubTranscript(t, true)
	t.Setenv("GC_SESSION", "")
	at := time.Date(2026, 12, 20, 9, 0, 0, 0, time.UTC)
	for _, channel := range []struct {
		name   string
		normal bool
	}{{name: "system-prompt channel"}, {name: "normal-prompt channel", normal: true}} {
		t.Run(channel.name, func(t *testing.T) {
			city := withAssignedSkill(t, launchHintsCity(t, "Claim your assigned work.", channel.normal))
			for _, start := range []struct {
				name string
				mode launchMode
				meta map[string]string
			}{
				{name: "a new conversation", mode: launchModes[0], meta: map[string]string{"session_key": ""}},
				{name: "a resume with work waiting", mode: launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}, meta: map[string]string{"started_config_hash": "cfg", session.SystemPromptSessionKeyMetadataKey: "KEY"}},
			} {
				t.Run(start.name, func(t *testing.T) {
					mode, meta := start.mode, maps.Clone(start.meta)
					if channel.normal {
						// A conversation on the normal-prompt channel
						// carries no prompt in its system prompt.
						mode.systemPromptKey = ""
						delete(meta, session.SystemPromptSessionKeyMetadataKey)
					}
					sp := runtime.NewFake()
					mgr, store := launchHintsManager(t, city, sp, func(session.Info) (bool, error) { return true, nil }, at)
					info := suspendedWorker(t, city, mgr, store, meta)
					controller := reconcilerLaunchOf(t, controllerResolution(t, city, info, at), mode)
					if !strings.Contains(carriedPrompt(controller, channel.normal), skillsAppendixHeading) {
						t.Fatalf("test setup: the controller's start carries %q, want the assigned-skills appendix", abbreviate(carriedPrompt(controller, channel.normal)))
					}
					command := "claude --resume " + info.SessionKey
					caller := runtime.Config{WorkDir: city.path}
					if mode.sessionKey == "" {
						command, caller.BeginsConversation = "claude", true
					}
					sp.Calls = nil
					if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), info.ID, command, caller); err != nil {
						t.Fatalf("Attach: %v", err)
					}
					starts, _ := startsOf(sp.Calls, info.SessionName, "")
					if len(starts) != 1 {
						t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
					}
					if got, want := launchTextOf(starts[0]), launchTextOf(controller); got != want {
						t.Errorf("launch sends %+v, want the controller's %+v", got, want)
					}
				})
			}
		})
	}
}

// beaconStamp is the time a launch stamped the beacon its first message, or
// on the system-prompt channel its system prompt, opens with: a CLI launch
// stamps it with its own clock.
func beaconStamp(t *testing.T, cfg runtime.Config) time.Time {
	t.Helper()
	text := firstMessage(cfg)
	_, rest, ok := strings.Cut(text, " \u2022 ")
	if !ok || len(rest) < len("2006-01-02T15:04:05") {
		t.Fatalf("first message = %q, want it to open with a beacon", text)
	}
	at, err := time.ParseInLocation("2006-01-02T15:04:05", rest[:len("2006-01-02T15:04:05")], time.Local)
	if err != nil {
		t.Fatalf("parsing the beacon's stamp in %q: %v", text, err)
	}
	return at
}

// TestCLIOneStepCreateSendsTheControllersFreshStart pins the CLI's creates
// that start the session they create, on each channel: gc session new with no
// controller, and the template start without one, of an agent's template and
// of a configured named session. Each builds its handle through the CLI's
// worker factory (newWorkerSessionHandleForResolvedRuntimeWithConfig) and
// creates it started; the test builds the row each one builds, since the
// paths take their provider from GC_SESSION, whose fake runtime gets no
// startup text on any start. The factory installs the launch hook
// (cliLaunchHints), so the new conversation sends exactly what the
// controller's fresh start of the created row sends, and the row records the
// conversation as begun with the prompt in its system prompt exactly when the
// launch passed the system prompt file.
func TestCLIOneStepCreateSendsTheControllersFreshStart(t *testing.T) {
	t.Setenv("GC_SESSION", "")
	type create struct {
		alias, explicitName, template string
		meta                          map[string]string
	}
	for _, channel := range []struct {
		name   string
		normal bool
	}{{name: "system-prompt channel"}, {name: "normal-prompt channel", normal: true}} {
		for _, path := range []struct {
			name  string
			named bool
			row   func(t *testing.T, city contractCity) create
		}{
			{name: "gc session new", row: func(*testing.T, contractCity) create {
				return create{template: "worker", meta: map[string]string{"agent_name": "worker", "session_origin": "manual"}}
			}},
			{name: "the template start of an agent's template", row: func(t *testing.T, city contractCity) create {
				agent := &city.cfg.Agents[0]
				explicitName, err := sessionExplicitNameForNewSession(city.path, loadedCityName(city.cfg, city.path), city.cfg.Rigs, agent, "")
				if err != nil {
					t.Fatalf("sessionExplicitNameForNewSession: %v", err)
				}
				qualified := workdirutil.SessionQualifiedName(city.path, *agent, city.cfg.Rigs, "", explicitName)
				return create{explicitName: explicitName, template: agent.QualifiedName(), meta: map[string]string{"agent_name": qualified, "session_origin": "manual"}}
			}},
			{name: "the template start of a configured named session", named: true, row: func(t *testing.T, city contractCity) create {
				spec, ok := findNamedSessionSpec(city.cfg, loadedCityName(city.cfg, city.path), "worker")
				if !ok {
					t.Fatal("test setup: no configured named session worker")
				}
				return create{alias: spec.Identity, explicitName: spec.SessionName, template: namedSessionBackingTemplate(spec), meta: map[string]string{
					namedSessionMetadataKey:      boolMetadata(true),
					namedSessionIdentityMetadata: spec.Identity,
					namedSessionModeMetadata:     spec.Mode,
					"session_origin":             "named",
				}}
			}},
		} {
			t.Run(channel.name+", "+path.name, func(t *testing.T) {
				city := launchHintsCity(t, "Claim your assigned work.", channel.normal)
				if path.named {
					city.cfg.NamedSessions = []config.NamedSession{{Template: "worker"}}
				}
				row := path.row(t, city)
				store := beads.NewMemStore()
				sp := runtime.NewFake()
				command, err := resolvedSessionCommand(city.path, city.resolved, nil, "")
				if err != nil {
					t.Fatalf("resolvedSessionCommand: %v", err)
				}
				handle, err := newWorkerSessionHandleForResolvedRuntimeWithConfig(city.path, store, sp, city.cfg, row.alias, row.explicitName, row.template, "", command, "claude", city.path, "", city.resolved, row.meta)
				if err != nil {
					t.Fatalf("newWorkerSessionHandleForResolvedRuntimeWithConfig: %v", err)
				}
				info, err := handle.Create(context.Background(), worker.CreateModeStarted)
				if err != nil {
					t.Fatalf("Create: %v", err)
				}
				starts, _ := startsOf(sp.Calls, info.SessionName, "")
				if len(starts) != 1 {
					t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
				}
				b, err := store.Get(info.ID)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				fresh := reconcilerLaunchOf(t, controllerResolution(t, city, sessiontest.SeedBead(t, b), beaconStamp(t, starts[0])), launchModes[0])
				if channel.normal != (fresh.SystemPromptFileFlag == "") || !strings.Contains(carriedPrompt(fresh, channel.normal), contractPromptBody) {
					t.Fatalf("test setup: the controller's fresh start carries its prompt %q via %q", abbreviate(carriedPrompt(fresh, channel.normal)), fresh.SystemPromptFileFlag)
				}
				if got, want := launchTextOf(starts[0]), launchTextOf(fresh); got != want {
					t.Errorf("the new conversation sends %+v, want the controller's fresh start's %+v", got, want)
				}
				want := ""
				if !channel.normal {
					want = b.Metadata["session_key"]
				}
				if got := b.Metadata[session.SystemPromptSessionKeyMetadataKey]; got != want || (!channel.normal && got == "") {
					t.Errorf("row records system prompt conversation %q, want %q", got, want)
				}
			})
		}
	}
}

// TestCLIWorkerFactoryResolvesATemplateOnlyAtALaunch pins that a CLI worker
// factory resolves a session's template only when its launch hook settles a
// launch (cliLaunchTemplate): building the factory and a handle, and a create
// that leaves the start to the controller, resolve nothing, and a create that
// starts its session resolves the created row once. The resource census holds
// test bodies that reach CLI factories, such as the wake's through
// named-session materialization, to no resource use, and it reads a
// resolution as reaching the managed Dolt recovery's sleep and subprocess.
func TestCLIWorkerFactoryResolvesATemplateOnlyAtALaunch(t *testing.T) {
	t.Setenv("GC_SESSION", "")
	var resolved []string
	prev := cliLaunchTemplate
	t.Cleanup(func() { cliLaunchTemplate = prev })
	cliLaunchTemplate = func(bp *agentBuildParams, info session.Info, now time.Time) templateResolution {
		resolved = append(resolved, info.ID)
		return prev(bp, info, now)
	}
	city := launchHintsCity(t, "Claim your assigned work.", false)
	store := beads.NewMemStore()
	sp := runtime.NewFake()
	command, err := resolvedSessionCommand(city.path, city.resolved, nil, "")
	if err != nil {
		t.Fatalf("resolvedSessionCommand: %v", err)
	}
	newHandle := func() worker.Handle {
		t.Helper()
		handle, err := newWorkerSessionHandleForResolvedRuntimeWithConfig(city.path, store, sp, city.cfg, "", "", "worker", "", command, "claude", city.path, "", city.resolved, map[string]string{"agent_name": "worker", "session_origin": "manual"})
		if err != nil {
			t.Fatalf("newWorkerSessionHandleForResolvedRuntimeWithConfig: %v", err)
		}
		return handle
	}
	deferred := newHandle()
	if len(resolved) != 0 {
		t.Fatalf("building a factory and a handle resolved %q, want nothing", resolved)
	}
	if _, err := deferred.Create(context.Background(), worker.CreateModeDeferred); err != nil {
		t.Fatalf("Create deferred: %v", err)
	}
	if len(resolved) != 0 {
		t.Fatalf("a create that leaves the start to the controller resolved %q, want nothing", resolved)
	}
	info, err := newHandle().Create(context.Background(), worker.CreateModeStarted)
	if err != nil {
		t.Fatalf("Create started: %v", err)
	}
	if want := []string{info.ID}; !slices.Equal(resolved, want) {
		t.Errorf("a create that starts its session resolved %q, want its row %q once", resolved, want)
	}
	starts, _ := startsOf(sp.Calls, info.SessionName, "")
	if len(starts) != 1 || !strings.HasPrefix(firstMessage(starts[0]), "[test-city] ") {
		t.Errorf("starts = %+v, want one that opens with the resolved row's beacon", starts)
	}
}

// TestAPILaunchPlannerBeginsAConversationAsTheControllerStartsIt pins the
// launch planner the API's worker factories install
// (controllerState.PlanSessionLaunch), through which the API's creates that
// start the session they create settle their launch, on each channel: for the
// row of an on-demand named session the API materializes at its first
// reference, a launch that begins a conversation gets exactly what the
// controller's fresh start of the row gets.
func TestAPILaunchPlannerBeginsAConversationAsTheControllerStartsIt(t *testing.T) {
	t.Setenv("GC_SESSION", "")
	for _, channel := range []struct {
		name   string
		normal bool
	}{{name: "system-prompt channel"}, {name: "normal-prompt channel", normal: true}} {
		t.Run(channel.name, func(t *testing.T) {
			city := launchHintsCity(t, "Claim your assigned work.", channel.normal)
			city.cfg.NamedSessions = []config.NamedSession{{Template: "worker", Mode: "on_demand"}}
			spec, ok := findNamedSessionSpec(city.cfg, loadedCityName(city.cfg, city.path), "worker")
			if !ok {
				t.Fatal("test setup: no configured named session worker")
			}
			store := beads.NewMemStore()
			b, err := store.Create(beads.Bead{Title: spec.Identity, Type: sessionBeadType, Labels: []string{sessionBeadLabel}, Metadata: map[string]string{
				"template":                   namedSessionBackingTemplate(spec),
				"session_name":               spec.SessionName,
				"alias":                      spec.Identity,
				"work_dir":                   city.path,
				"session_key":                "new",
				"state":                      "creating",
				namedSessionMetadataKey:      boolMetadata(true),
				namedSessionIdentityMetadata: spec.Identity,
				namedSessionModeMetadata:     spec.Mode,
				"session_origin":             "named",
			}})
			if err != nil {
				t.Fatalf("Create(session): %v", err)
			}
			info := sessiontest.SeedBead(t, b)
			got, err := city.controllerState().PlanSessionLaunch(context.Background(), info, session.PersistedResponse{}, runtime.Config{WorkDir: city.path, BeginsConversation: true})
			if err != nil {
				t.Fatalf("PlanSessionLaunch: %v", err)
			}
			fresh := reconcilerLaunchOf(t, controllerResolution(t, city, info, beaconStamp(t, got)), launchModes[0])
			if channel.normal != (fresh.SystemPromptFileFlag == "") || !strings.Contains(carriedPrompt(fresh, channel.normal), contractPromptBody) {
				t.Fatalf("test setup: the controller's fresh start carries its prompt %q via %q", abbreviate(carriedPrompt(fresh, channel.normal)), fresh.SystemPromptFileFlag)
			}
			if got, want := launchTextOf(got), launchTextOf(fresh); got != want {
				t.Errorf("the planner sends %+v, want the controller's fresh start's %+v", got, want)
			}
		})
	}
}
