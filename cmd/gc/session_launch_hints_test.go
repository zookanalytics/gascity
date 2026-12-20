package main

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
)

// TestLaunchHintsSendTheOpeningTextByTheRule pins the session Manager's
// launch hook for the CLI's and the API's starts. The hints a handle is built
// with are a caller's and carry no opening text (applyTo). At the launch the
// hook adds the agent's opening text, its nudge rendered for the session,
// when the conversation is new, when work waits for the session, or when the
// work read fails, and adds nothing otherwise. A conversation that began with
// the prompt in its system prompt gets the opener; a launch that replays the
// prompt gets the nudge after it.
func TestLaunchHintsSendTheOpeningTextByTheRule(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = "Claim {{.SessionID}} as {{.Session}}."
	const opening = "Claim gc-7 as worker-gc-7."
	recorded := launchMode{name: "a conversation that began with the prompt in its system prompt", startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}
	replayed := launchMode{name: "a conversation that replays the prompt", startedHash: "cfg", sessionKey: "warm"}
	fresh := launchMode{name: "a new conversation"}
	noWork := func(session.Info) (bool, error) { return false, nil }
	work := func(session.Info) (bool, error) { return true, nil }
	unread := func(session.Info) (bool, error) { return false, errors.New("the work store did not answer") }
	opener := func(t *testing.T, got string) {
		t.Helper()
		if !strings.HasPrefix(got, "[test-city] worker") || !strings.HasSuffix(got, "\n\n"+opening) {
			t.Errorf("first turn = %q, want the beacon, a blank line, then %q", got, opening)
		}
	}
	for _, tc := range []struct {
		name  string
		mode  launchMode
		probe openWorkProbe
		// check judges the launch's first turn; caller is the first turn of
		// the caller's hints, which the launch starts from.
		check func(t *testing.T, got, caller string)
	}{
		{name: "no work waits for a recorded conversation", mode: recorded, probe: noWork, check: func(t *testing.T, got, _ string) {
			if got != "" {
				t.Errorf("first turn = %q, want nothing typed", got)
			}
		}},
		{name: "work waits for a recorded conversation", mode: recorded, probe: work, check: func(t *testing.T, got, _ string) { opener(t, got) }},
		{name: "a work read that fails", mode: recorded, probe: unread, check: func(t *testing.T, got, _ string) { opener(t, got) }},
		{name: "no work waits for a replayed conversation", mode: replayed, probe: noWork, check: func(t *testing.T, got, caller string) {
			if got != caller || !strings.Contains(got, contractPromptBody) || strings.Contains(got, "Claim ") {
				t.Errorf("first turn = %q, want the replayed prompt alone (%q)", got, caller)
			}
		}},
		{name: "work waits for a replayed conversation", mode: replayed, probe: work, check: func(t *testing.T, got, caller string) {
			if want := caller + startupPromptNudgeSeparator + opening; got != want {
				t.Errorf("first turn = %q, want the replayed prompt, then the opening text (%q)", got, want)
			}
		}},
		{name: "a new conversation with no work", mode: fresh, probe: noWork, check: func(t *testing.T, got, caller string) {
			if want := caller + startupPromptNudgeSeparator + opening; got != want {
				t.Errorf("first turn = %q, want the prompt, then the opening text (%q)", got, want)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := city.sessionInfo(tc.mode)
			info.ID, info.SessionName = "gc-7", "worker-gc-7"
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			got, err := startupPromptCity{path: city.path, cfg: city.cfg}.launchHints(tc.probe)(context.Background(), info, caller)
			if err != nil {
				t.Fatalf("launchHints: %v", err)
			}
			tc.check(t, got.Nudge, caller.Nudge)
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
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = "You hold {{.Bead}}."
	info := city.sessionInfo(launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"})
	info.ID, info.SessionName = "gc-7", "worker-gc-7"
	hooks := startupPromptCity{path: city.path, cfg: city.cfg}
	if _, err := hooks.launchHints(func(session.Info) (bool, error) { return false, nil })(context.Background(), info, runtime.Config{}); err != nil {
		t.Fatalf("launchHints with no work = %v, want no render and no error", err)
	}
	_, err := hooks.launchHints(func(session.Info) (bool, error) { return true, nil })(context.Background(), info, runtime.Config{})
	if err == nil || !strings.Contains(err.Error(), `agent "worker"`) || !strings.Contains(err.Error(), "nudge") {
		t.Fatalf("launchHints with work = %v, want an error naming the agent and its nudge", err)
	}
}

// TestLaunchHintsLeaveAClientChatAlone pins that the hook adds nothing to a
// launch applyTo delivers nothing to, such as a client's provider chat, which
// no start path gives a worker persona.
func TestLaunchHintsLeaveAClientChatAlone(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = "Claim your work."
	city.cfg.Agents[0].Implicit = true
	info := city.sessionInfo(launchMode{})
	info.ID, info.SessionOrigin, info.Alias = "gc-7", "manual", "someone-else"
	if !isClientProviderChat(&city.cfg.Agents[0], info.SessionOrigin, info.Alias) {
		t.Fatal("the session is not a client's provider chat")
	}
	got, err := startupPromptCity{path: city.path, cfg: city.cfg}.launchHints(func(session.Info) (bool, error) { return true, nil })(context.Background(), info, runtime.Config{})
	if err != nil || got.Nudge != "" {
		t.Errorf("client chat's launch = %q, %v; want nothing typed", got.Nudge, err)
	}
}

// TestCLILaunchHintsOpenTheirWorkLegsOnlyToReadWork pins the CLI's launch
// hook (cliLaunchHints), which every CLI worker factory carries. Building it
// opens no store, and neither does a launch that begins a new conversation,
// which owes the opening text whatever work waits. A launch that continues a
// conversation opens the work legs (cliLaunchWorkLegs) and reads the
// session's work over them: no work sends nothing, and work routed to the
// session sends the opening text. Legs that do not open count as work.
func TestCLILaunchHintsOpenTheirWorkLegsOnlyToReadWork(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = "Claim {{.SessionID}} as {{.Session}}."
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
	// launch returns the first turn the hook settles for a caller's start of
	// the session in mode, and the caller's own first turn.
	launch := func(t *testing.T, mode launchMode) (string, string) {
		t.Helper()
		info := city.sessionInfo(mode)
		info.ID, info.SessionName = "gc-7", "worker-gc-7"
		caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
		if err != nil {
			t.Fatalf("ApplyStartupPrompt: %v", err)
		}
		got, err := hook(context.Background(), info, caller)
		if err != nil {
			t.Fatalf("hook: %v", err)
		}
		return got.Nudge, caller.Nudge
	}
	opener := func(t *testing.T, got string) {
		t.Helper()
		if !strings.HasPrefix(got, "[test-city] worker") || !strings.HasSuffix(got, "\n\n"+opening) {
			t.Errorf("first turn = %q, want the beacon, a blank line, then %q", got, opening)
		}
	}
	recorded := launchMode{startedHash: "cfg", sessionKey: "warm", systemPromptKey: "warm"}

	got, caller := launch(t, launchMode{})
	if want := caller + startupPromptNudgeSeparator + opening; got != want {
		t.Errorf("a new conversation's first turn = %q, want the prompt, then the opening text (%q)", got, want)
	}
	if opens != 0 {
		t.Fatalf("a new conversation's launch opened the work legs %d times, want none", opens)
	}
	if got, _ := launch(t, recorded); got != "" {
		t.Errorf("first turn with no work = %q, want nothing typed", got)
	}
	openErr = errors.New("the city's store did not open")
	got, _ = launch(t, recorded)
	opener(t, got)
	openErr = nil
	if _, err := store.Create(beads.Bead{Title: "routed task", Type: "task", Assignee: "gc-7"}); err != nil {
		t.Fatalf("Create(task): %v", err)
	}
	got, _ = launch(t, recorded)
	opener(t, got)
	if opens != 3 {
		t.Errorf("three launches that continue a conversation opened the work legs %d times, want once each", opens)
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

// TestLaunchHintsGiveAStaleKeyRelaunchItsOpeningText pins the switch from a
// resume to a new conversation on the session Manager's starts, with the
// city's launch hook. A caller's start of a session with no work waiting
// resumes its conversation with no opening text. When that resume dies at
// startup on a stale key, the relaunch begins a new conversation, which gets
// the static text and then the opening text, as any new conversation the
// Manager begins does: the prompt rendered for the session, then the nudge.
// That holds on both channels: for a conversation whose prompt rode its system
// prompt, whose caller's hints type nothing, and for one that replayed it. A
// message the caller sent follows the relaunch's first turn.
func TestLaunchHintsGiveAStaleKeyRelaunchItsOpeningText(t *testing.T) {
	city := newContractCity(t, contractPromptBody)
	city.cfg.Agents[0].Nudge = "Claim {{.SessionID}} as {{.Session}}."
	noWork := func(session.Info) (bool, error) { return false, nil }
	for _, tc := range []struct {
		name         string
		systemPrompt bool
		message      string
	}{
		{name: "system-prompt channel, a submit", systemPrompt: true, message: "hello"},
		{name: "system-prompt channel, an attach", systemPrompt: true},
		{name: "normal-prompt channel, a submit", message: "hello"},
		{name: "normal-prompt channel, an attach"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := beads.NewMemStore()
			sp := &startupDeathOnceProvider{Fake: runtime.NewFake()}
			hook := startupPromptCity{path: city.path, cfg: city.cfg}.launchHints(noWork)
			mgr := session.NewManagerWithOptions(beadstest.Sessions(store), sp, session.WithCityPath(city.path),
				session.WithLaunchHints(hook), session.WithStaleKeyDetectionWaiter(immediateSessionStaleKeyDetectionWaiter))
			created, err := mgr.CreateSession(context.Background(), session.CreateOptions{
				Template: "worker",
				Command:  "claude",
				WorkDir:  city.path,
				Provider: "claude",
				Resume:   session.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
				// A pool worker's conversation is relaunched fresh when its
				// resume fails; a committed manual one is kept instead.
				ExtraMeta: map[string]string{"session_origin": "ephemeral"},
			})
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			// The conversation is committed, so the caller's start resumes it,
			// and on the system-prompt channel it is recorded as begun with the
			// prompt in its system prompt.
			if err := store.SetMetadata(created.ID, "started_config_hash", "cfg"); err != nil {
				t.Fatal(err)
			}
			if tc.systemPrompt {
				if err := store.SetMetadata(created.ID, session.SystemPromptSessionKeyMetadataKey, created.SessionKey); err != nil {
					t.Fatal(err)
				}
			}
			if err := mgr.Suspend(context.Background(), testOperatorIn(t, city.path), created.ID, false); err != nil {
				t.Fatalf("Suspend: %v", err)
			}
			info, err := mgr.Get(created.ID)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			if info.SessionKey == "" || info.SystemPromptCarriesPrompt() != tc.systemPrompt {
				t.Fatalf("session key %q, prompt in its system prompt %t; want a key, and %t", info.SessionKey, info.SystemPromptCarriesPrompt(), tc.systemPrompt)
			}
			caller, err := city.controllerState().ApplyStartupPrompt(info, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt: %v", err)
			}
			if tc.systemPrompt != (caller.Nudge == "") {
				t.Fatalf("caller's first turn = %q; want nothing typed only where the prompt rides the system prompt", caller.Nudge)
			}
			fresh := info
			fresh.SessionKey, fresh.StartedConfigHash, fresh.SystemPromptSessionKey = "", "", ""
			replay, err := city.controllerState().ApplyStartupPrompt(fresh, city.resolved, "", runtime.Config{WorkDir: city.path})
			if err != nil {
				t.Fatalf("ApplyStartupPrompt for a new conversation: %v", err)
			}
			want := replay.Nudge + startupPromptNudgeSeparator + "Claim " + info.ID + " as " + info.SessionName + "."

			sp.Calls = nil
			sp.armed = true
			resume := "claude --resume " + info.SessionKey
			if tc.message != "" {
				_, err = mgr.Send(context.Background(), testOperatorIn(t, city.path), info.ID, tc.message, resume, caller)
			} else {
				err = mgr.Attach(context.Background(), testOperatorIn(t, city.path), info.ID, resume, caller)
			}
			if err != nil {
				t.Fatalf("start: %v", err)
			}
			relaunchAt, messageAt := -1, -1
			for i, call := range sp.Calls {
				switch {
				case call.Method == "Start" && call.Name == info.SessionName:
					relaunchAt = i
				case tc.message != "" && call.Method == "Nudge" && call.Name == info.SessionName && call.Message == tc.message:
					messageAt = i
				}
			}
			if relaunchAt < 0 {
				t.Fatalf("calls = %#v, want the relaunch's Start of %s", sp.Calls, info.SessionName)
			}
			relaunch := sp.Calls[relaunchAt].Config
			if strings.Contains(relaunch.Command, "--resume") {
				t.Errorf("relaunch command = %q, want a fresh start", relaunch.Command)
			}
			if relaunch.Nudge != want {
				t.Errorf("relaunch's first turn = %q, want the prompt, then the opening text (%q)", relaunch.Nudge, want)
			}
			if relaunch.SystemPrompt != caller.SystemPrompt || relaunch.SystemPromptFileFlag != caller.SystemPromptFileFlag {
				t.Errorf("relaunch's system prompt = %q via %q, want the caller's %q via %q", abbreviate(relaunch.SystemPrompt), relaunch.SystemPromptFileFlag, abbreviate(caller.SystemPrompt), caller.SystemPromptFileFlag)
			}
			if tc.message != "" && messageAt < relaunchAt {
				t.Errorf("calls = %#v, want the message %q after the relaunch's first turn", sp.Calls, tc.message)
			}
		})
	}
}
