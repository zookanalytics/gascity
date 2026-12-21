package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/fsys"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/shellquote"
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
// with are a caller's and carry no opening text (applyTo). At the launch the
// hook plans the start as the controller plans its own: a launch that begins
// a conversation gets the opening text, and a resume gets it when work waits
// for the session or the work read fails, and nothing more otherwise. A
// conversation that began with the prompt in its system prompt gets the
// opener alone; a resume that replays the prompt, the beacon its first line,
// gets the nudge after it.
func TestLaunchHintsSendTheOpeningTextByTheRule(t *testing.T) {
	city := launchHintsCity(t, "Claim {{.SessionID}} as {{.Session}}.", false)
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
		check  func(t *testing.T, got, caller runtime.Config)
	}{
		{name: "no work waits for a recorded conversation", mode: recorded, probe: noWork, check: func(t *testing.T, got, _ runtime.Config) {
			if first := firstMessage(got); first != "" {
				t.Errorf("first message = %q, want nothing typed", first)
			}
		}},
		{name: "work waits for a recorded conversation", mode: recorded, probe: work, check: func(t *testing.T, got, _ runtime.Config) { opener(t, got) }},
		{name: "a work read that fails", mode: recorded, probe: unread, check: func(t *testing.T, got, _ runtime.Config) { opener(t, got) }},
		{name: "no work waits for a replayed conversation", mode: replayed, probe: noWork, check: func(t *testing.T, got, caller runtime.Config) {
			if got.Nudge != caller.Nudge || !strings.HasPrefix(got.Nudge, "[test-city] worker") || !strings.Contains(got.Nudge, contractPromptBody) || strings.Contains(got.Nudge, "Claim ") {
				t.Errorf("first message = %q, want the replayed prompt alone, the beacon its first line (%q)", got.Nudge, caller.Nudge)
			}
		}},
		{name: "work waits for a replayed conversation", mode: replayed, probe: work, check: func(t *testing.T, got, caller runtime.Config) {
			if want := caller.Nudge + startupPromptNudgeSeparator + opening; got.Nudge != want {
				t.Errorf("first message = %q, want the replayed prompt, then the opening text (%q)", got.Nudge, want)
			}
		}},
		{name: "a new conversation with no work", mode: launchMode{sessionKey: "new"}, begins: true, probe: noWork, check: func(t *testing.T, got, _ runtime.Config) { opener(t, got) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := city.sessionInfo(tc.mode)
			info.ID, info.SessionName = "gc-7", "worker-gc-7"
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			caller.BeginsConversation = tc.begins
			got, err := startupPromptCity{path: city.path, cfg: city.cfg}.launchHints(tc.probe)(context.Background(), info, session.PersistedResponse{}, caller)
			if err != nil {
				t.Fatalf("launchHints: %v", err)
			}
			tc.check(t, got, caller)
			if got.SystemPrompt != caller.SystemPrompt || got.SystemPromptFileFlag != caller.SystemPromptFileFlag {
				t.Errorf("system prompt = %q via %q, want the caller's %q via %q", abbreviate(got.SystemPrompt), got.SystemPromptFileFlag, abbreviate(caller.SystemPrompt), caller.SystemPromptFileFlag)
			}
		})
	}
}

// TestLaunchHintsRefuseANudgeThatFailsToRender pins that a launch owing the
// opening text whose nudge fails to render is refused, naming the agent and
// the field, and that a launch owing none never renders it.
func TestLaunchHintsRefuseANudgeThatFailsToRender(t *testing.T) {
	city := launchHintsCity(t, "You hold {{.Bead}}.", false)
	info := city.sessionInfo(launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"})
	info.ID, info.SessionName = "gc-7", "worker-gc-7"
	hooks := startupPromptCity{path: city.path, cfg: city.cfg}
	if _, err := hooks.launchHints(func(session.Info) (bool, error) { return false, nil })(context.Background(), info, session.PersistedResponse{}, runtime.Config{}); err != nil {
		t.Fatalf("launchHints with no work = %v, want no render and no error", err)
	}
	_, err := hooks.launchHints(func(session.Info) (bool, error) { return true, nil })(context.Background(), info, session.PersistedResponse{}, runtime.Config{})
	if err == nil || !strings.Contains(err.Error(), `agent "worker"`) || !strings.Contains(err.Error(), "nudge") {
		t.Fatalf("launchHints with work = %v, want an error naming the agent and its nudge", err)
	}
}

// TestLaunchHintsLeaveAClientChatAlone pins that the hook adds nothing to a
// launch applyTo delivers nothing to, such as a client's provider chat, which
// no start path gives a worker persona.
func TestLaunchHintsLeaveAClientChatAlone(t *testing.T) {
	city := launchHintsCity(t, "Claim your work.", false)
	city.cfg.Agents[0].Implicit = true
	info := city.sessionInfo(launchMode{})
	info.ID, info.SessionOrigin, info.Alias = "gc-7", "manual", "someone-else"
	if !isClientProviderChat(&city.cfg.Agents[0], info.SessionOrigin, info.Alias) {
		t.Fatal("the session is not a client's provider chat")
	}
	got, err := startupPromptCity{path: city.path, cfg: city.cfg}.launchHints(func(session.Info) (bool, error) { return true, nil })(context.Background(), info, session.PersistedResponse{}, runtime.Config{BeginsConversation: true})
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

	hook := cliLaunchHints(city.path, city.cfg)
	if opens != 0 {
		t.Fatalf("building the hook opened the work legs %d times, want none", opens)
	}
	// launch returns the first message the hook settles for a caller's start
	// of the session in mode, marked as beginning a conversation with begins.
	launch := func(t *testing.T, mode launchMode, begins bool) string {
		t.Helper()
		info := city.sessionInfo(mode)
		info.ID, info.SessionName = "gc-7", "worker-gc-7"
		caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
		if err != nil {
			t.Fatalf("ApplyStartupPrompt: %v", err)
		}
		caller.BeginsConversation = begins
		got, err := hook(context.Background(), info, session.PersistedResponse{}, caller)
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
	hook := startupPromptCity{path: city.path, cfg: city.cfg, now: func() time.Time { return at }}.launchHints(probe)
	return session.NewManagerWithOptions(beadstest.Sessions(store), sp, session.WithCityPath(city.path),
		session.WithLaunchHints(hook), session.WithStaleKeyDetectionWaiter(immediateSessionStaleKeyDetectionWaiter)), store
}

// suspendedWorker is the city's worker session, created by mgr and suspended,
// with meta written to its row first; KEY in a value stands for the session
// key the create minted.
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
		ExtraMeta: map[string]string{"session_origin": "ephemeral"},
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
// starts against the controller's, on each channel: the system-prompt channel
// of a provider with a system prompt flag, and the normal-prompt channel of
// one without. A new conversation the Manager begins, whether the start
// begins it or the stale-key recovery relaunches into it after a resume dies,
// sends exactly what the controller's fresh start of the session sends, and a
// message the caller sent follows it. On the system-prompt channel the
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
		agent := &city.cfg.Agents[0]
		tp, err := resolveTemplate(&agentBuildParams{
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
		}, agent, agent.QualifiedName(), nil)
		if err != nil {
			t.Fatalf("resolveTemplate: %v", err)
		}
		fresh := reconcilerLaunchOf(t, tp, launchModes[0])
		controllerFresh := launchTextOf(fresh)
		if first := firstMessage(fresh); !strings.HasPrefix(first, tp.Beacon) || !strings.Contains(first+fresh.Nudge, nudge) {
			t.Fatalf("%s: test setup: the controller's fresh start sends %q, then %q; want the beacon first and the nudge", channel.name, first, fresh.Nudge)
		}
		if channel.normal != (controllerFresh.SystemPromptFileFlag == "") {
			t.Fatalf("%s: test setup: the controller's fresh start passes the system prompt with %q", channel.name, controllerFresh.SystemPromptFileFlag)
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
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			sp.Calls = nil
			if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), id, "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("later wake: %v", err)
			}
			starts, _ := startsOf(sp.Calls, info.SessionName, "")
			if len(starts) != 1 {
				t.Fatalf("later wake launched %d times, want once", len(starts))
			}
			first := firstMessage(starts[0])
			switch {
			case !channel.normal && first != "":
				t.Errorf("later wake's first message = %q, want nothing typed", first)
			case channel.normal && (!strings.HasPrefix(first, "[test-city] worker") || !strings.Contains(first, contractPromptBody) || strings.Contains(first, nudge)):
				t.Errorf("later wake's first message = %q, want the static text alone, the beacon its first line", first)
			}
		}

		t.Run(channel.name+", a new conversation the Manager begins", func(t *testing.T) {
			sp := runtime.NewFake()
			mgr, store := launchHintsManager(t, city, sp, noWork, at)
			info := suspendedWorker(t, city, mgr, store, map[string]string{"session_key": ""})
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			caller.BeginsConversation = true
			sp.Calls = nil
			if _, err := mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, "hello", "claude", caller); err != nil {
				t.Fatalf("Send: %v", err)
			}
			starts, messageAt := startsOf(sp.Calls, info.SessionName, "hello")
			if len(starts) != 1 {
				t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
			}
			if got := launchTextOf(starts[0]); got != controllerFresh {
				t.Errorf("launch sends %+v, want the controller's fresh start's %+v", got, controllerFresh)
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
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			sp.Calls = nil
			sp.armed = true
			if _, err := mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, "hello", "claude --resume "+info.SessionKey, caller); err != nil {
				t.Fatalf("Send: %v", err)
			}
			starts, messageAt := startsOf(sp.Calls, info.SessionName, "hello")
			if len(starts) != 1 {
				t.Fatalf("calls = %#v, want the relaunch's Start of %s", sp.Calls, info.SessionName)
			}
			if got := launchTextOf(starts[0]); got != controllerFresh {
				t.Errorf("relaunch sends %+v, want the controller's fresh start's %+v", got, controllerFresh)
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
			controllerResume := launchTextOf(reconcilerLaunchOf(t, tp, mode))
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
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
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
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
				want = runtime.FormatBeaconAt("test-city", "worker", false, at) + "\n\nClaim your assigned work."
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
		session.WithLaunchHints(cliLaunchHints(city.path, city.cfg)), session.WithStaleKeyDetectionWaiter(immediateSessionStaleKeyDetectionWaiter))
	info := suspendedWorker(t, city, mgr, store, map[string]string{"started_config_hash": "cfg", session.SystemPromptSessionKeyMetadataKey: "KEY"})
	if _, err := legs.Create(beads.Bead{Title: "routed task", Type: "task", Assignee: info.ID}); err != nil {
		t.Fatalf("Create(task): %v", err)
	}
	caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
	if err != nil {
		t.Fatalf("ApplyStartupPrompt: %v", err)
	}
	sp.Calls = nil
	if err := mgr.Attach(context.Background(), testOperatorIn(t, city.path), info.ID, "claude --resume "+info.SessionKey, caller); err != nil {
		t.Fatalf("Attach: %v", err)
	}
	starts, _ := startsOf(sp.Calls, info.SessionName, "")
	if len(starts) != 1 {
		t.Fatalf("calls = %#v, want one Start of %s", sp.Calls, info.SessionName)
	}
	if first := firstMessage(starts[0]); !strings.HasPrefix(first, "[test-city] worker") || !strings.HasSuffix(first, "\n\nClaim your assigned work.") {
		t.Errorf("attach's first message = %q, want the beacon, a blank line, then the nudge", first)
	}
}
