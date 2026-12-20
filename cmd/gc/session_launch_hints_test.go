package main

import (
	"context"
	"errors"
	"strings"
	"testing"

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
