package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/runtime"
)

// launchHintsRecorder is a LaunchHints that settles a launch's first turn as
// its own opening text and records the sessions it was asked about.
type launchHintsRecorder struct {
	asked []string
	err   error
}

func (r *launchHintsRecorder) hints(_ context.Context, info Info, hints runtime.Config) (runtime.Config, error) {
	r.asked = append(r.asked, info.ID)
	if r.err != nil {
		return runtime.Config{}, r.err
	}
	hints.Nudge = "opening text for " + info.ID
	return hints, nil
}

// suspendedLaunchHintsSession is a session created and then suspended under a
// Manager whose LaunchHints is rec, with the fake's calls cleared.
func suspendedLaunchHintsSession(t *testing.T, rec *launchHintsRecorder) (*Manager, *runtime.Fake, Info) {
	t.Helper()
	sp := runtime.NewFake()
	mgr := newTestManager(t, beads.NewMemStore(), sp, WithLaunchHints(rec.hints))
	info, err := mgr.CreateSession(context.Background(), CreateOptions{Template: "helper", Command: "claude", WorkDir: "/tmp", Provider: "claude", ExtraMeta: map[string]string{"session_origin": "manual"}})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if len(rec.asked) != 0 {
		t.Fatalf("CreateSession asked LaunchHints about %v; its first start plans its own launch", rec.asked)
	}
	if err := mgr.Suspend(context.Background(), testActor(mgr, ActorOperator), info.ID, false); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	sp.Calls = nil
	return mgr, sp, info
}

// TestLaunchHintsSettleTheManagersOwnLaunch pins that one of the session
// Manager's own starts launches a session's runtime with what its LaunchHints
// returns for the session, so the launch's first turn is the text the hook
// settles, and that a caller's message follows that launch. A start that
// finds the runtime running launches nothing and asks nothing.
func TestLaunchHintsSettleTheManagersOwnLaunch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message string
		start   func(mgr *Manager, info Info) error
	}{
		{
			name:    "a submit",
			message: "hello",
			start: func(mgr *Manager, info Info) error {
				_, err := mgr.Send(context.Background(), testActor(mgr, ActorOperator), info.ID, "hello", "claude --resume "+info.SessionKey, runtime.Config{WorkDir: "/tmp"})
				return err
			},
		},
		{
			name: "an attach",
			start: func(mgr *Manager, info Info) error {
				return mgr.Attach(context.Background(), testActor(mgr, ActorOperator), info.ID, "claude --resume "+info.SessionKey, runtime.Config{WorkDir: "/tmp"})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rec := &launchHintsRecorder{}
			mgr, sp, info := suspendedLaunchHintsSession(t, rec)
			if err := tc.start(mgr, info); err != nil {
				t.Fatalf("start: %v", err)
			}
			if want := []string{info.ID}; !slices.Equal(rec.asked, want) {
				t.Fatalf("LaunchHints asked about %v, want %v", rec.asked, want)
			}
			startAt, messageAt := -1, -1
			for i, call := range sp.Calls {
				switch {
				case call.Method == "Start" && call.Name == info.SessionName:
					startAt = i
					if want := "opening text for " + info.ID; call.Config.Nudge != want {
						t.Errorf("launch's first turn = %q, want %q", call.Config.Nudge, want)
					}
				case tc.message != "" && call.Method == "Nudge" && call.Name == info.SessionName && call.Message == tc.message:
					messageAt = i
				}
			}
			if startAt < 0 {
				t.Fatalf("calls = %#v, want a Start of %s", sp.Calls, info.SessionName)
			}
			if tc.message != "" && messageAt < startAt {
				t.Errorf("calls = %#v, want the message %q after the launch", sp.Calls, tc.message)
			}
			if _, err := mgr.Send(context.Background(), testActor(mgr, ActorOperator), info.ID, "again", "claude --resume "+info.SessionKey, runtime.Config{WorkDir: "/tmp"}); err != nil {
				t.Fatalf("Send to the running session: %v", err)
			}
			if len(rec.asked) != 1 {
				t.Errorf("LaunchHints asked about %v, want no question for a running session", rec.asked)
			}
		})
	}
}

// TestLaunchHintsErrorRefusesTheStart pins that a LaunchHints error refuses
// the start before anything launches.
func TestLaunchHintsErrorRefusesTheStart(t *testing.T) {
	rec := &launchHintsRecorder{err: errors.New("the nudge does not render")}
	mgr, sp, info := suspendedLaunchHintsSession(t, rec)
	_, err := mgr.Send(context.Background(), testActor(mgr, ActorOperator), info.ID, "hello", "claude --resume "+info.SessionKey, runtime.Config{WorkDir: "/tmp"})
	if !errors.Is(err, rec.err) {
		t.Fatalf("Send error = %v, want the LaunchHints error", err)
	}
	for _, call := range sp.Calls {
		if call.Method == "Start" {
			t.Fatalf("calls = %#v, want nothing launched", sp.Calls)
		}
	}
	if sp.IsRunning(info.SessionName) {
		t.Fatalf("%s runs after a refused start", info.SessionName)
	}
}

// relaunchHintsRecorder is a LaunchHints that answers as the rule does: a
// launch that continues a conversation (a session key on the row) gets the
// caller's first turn with "+resume" after it, and one that begins a new
// conversation gets it with "+opening". It records the session key each call
// saw and the first turn each call was handed.
type relaunchHintsRecorder struct {
	keys   []string
	handed []string
}

func (r *relaunchHintsRecorder) hints(_ context.Context, info Info, hints runtime.Config) (runtime.Config, error) {
	r.keys = append(r.keys, info.SessionKey)
	r.handed = append(r.handed, hints.Nudge)
	if strings.TrimSpace(info.SessionKey) != "" {
		hints.Nudge += "+resume"
	} else {
		hints.Nudge += "+opening"
	}
	return hints, nil
}

// staleKeyResumeProvider fails the first Start after arming as a resume of a
// key the provider no longer has does: with dieOnStart the Start reports the
// death, and otherwise the runtime launches and is gone by the next IsRunning.
type staleKeyResumeProvider struct {
	*runtime.Fake
	armed      bool
	dieOnStart bool
	gone       bool
}

func (p *staleKeyResumeProvider) Start(ctx context.Context, name string, cfg runtime.Config) error {
	if !p.armed {
		return p.Fake.Start(ctx, name, cfg)
	}
	p.armed = false
	if p.dieOnStart {
		return fmt.Errorf("%w: session %q", runtime.ErrSessionDiedDuringStartup, name)
	}
	p.gone = true
	return p.Fake.Start(ctx, name, cfg)
}

func (p *staleKeyResumeProvider) IsRunning(name string) bool {
	if p.gone {
		p.gone = false
		_ = p.Stop(name)
		return false
	}
	return p.Fake.IsRunning(name)
}

// TestLaunchHintsSettleAStaleKeyRelaunchAgain pins that one of the Manager's
// own starts whose resume dies at startup, and which the stale-key recovery
// relaunches as a new conversation, settles the relaunch again: it asks the
// launch hook about the session as the recovery left it, with the hints the
// start's caller built and not the ones the first settle returned, launches
// the new conversation with what the hook returns, and sends the caller's
// message after it. Both ways a resume dies at startup take the recovery: a
// Start that reports the death, and a runtime gone by the stale-key check.
func TestLaunchHintsSettleAStaleKeyRelaunchAgain(t *testing.T) {
	for _, death := range []struct {
		name       string
		dieOnStart bool
	}{
		{name: "the Start reports the death", dieOnStart: true},
		{name: "the runtime is gone after the Start"},
	} {
		for _, start := range []struct {
			name    string
			message string
		}{
			{name: "a submit", message: "hello"},
			{name: "an attach"},
		} {
			t.Run(death.name+", "+start.name, func(t *testing.T) {
				rec := &relaunchHintsRecorder{}
				sp := &staleKeyResumeProvider{Fake: runtime.NewFake(), dieOnStart: death.dieOnStart}
				mgr := newTestManager(t, beads.NewMemStore(), sp, WithLaunchHints(rec.hints), WithStaleKeyDetectionWaiter(immediateStaleKeyDetectionWaiter))
				info, err := mgr.CreateSession(context.Background(), CreateOptions{
					Template: "worker",
					Command:  "claude",
					WorkDir:  "/tmp",
					Provider: "claude",
					Resume:   ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
					ExtraMeta: map[string]string{
						"session_origin": "manual",
					},
				})
				if err != nil {
					t.Fatalf("CreateSession: %v", err)
				}
				if info.SessionKey == "" {
					t.Fatal("CreateSession minted no session key")
				}
				if err := mgr.Suspend(context.Background(), testActor(mgr, ActorOperator), info.ID, false); err != nil {
					t.Fatalf("Suspend: %v", err)
				}
				sp.Calls = nil
				sp.armed = true
				resume := "claude --resume " + info.SessionKey
				caller := runtime.Config{WorkDir: "/tmp", Nudge: "static"}
				if start.message != "" {
					_, err = mgr.Send(context.Background(), testActor(mgr, ActorOperator), info.ID, start.message, resume, caller)
				} else {
					err = mgr.Attach(context.Background(), testActor(mgr, ActorOperator), info.ID, resume, caller)
				}
				if err != nil {
					t.Fatalf("start: %v", err)
				}
				if want := []string{info.SessionKey, ""}; !slices.Equal(rec.keys, want) {
					t.Fatalf("LaunchHints saw session keys %q, want the resume's then the relaunch's %q", rec.keys, want)
				}
				if want := []string{"static", "static"}; !slices.Equal(rec.handed, want) {
					t.Errorf("LaunchHints was handed first turns %q, want the caller's both times %q", rec.handed, want)
				}
				relaunchAt, messageAt := -1, -1
				for i, call := range sp.Calls {
					switch {
					case call.Method == "Start" && call.Name == info.SessionName:
						relaunchAt = i
					case start.message != "" && call.Method == "Nudge" && call.Name == info.SessionName && call.Message == start.message:
						messageAt = i
					}
				}
				if relaunchAt < 0 {
					t.Fatalf("calls = %#v, want a Start of %s", sp.Calls, info.SessionName)
				}
				relaunch := sp.Calls[relaunchAt].Config
				if strings.Contains(relaunch.Command, "--resume") {
					t.Errorf("relaunch command = %q, want a fresh start", relaunch.Command)
				}
				if want := "static+opening"; relaunch.Nudge != want {
					t.Errorf("relaunch's first turn = %q, want %q", relaunch.Nudge, want)
				}
				if relaunch.Env["GC_TEMPLATE"] != "worker" || relaunch.Env["GC_DIR"] != "/tmp" {
					t.Errorf("relaunch env has GC_TEMPLATE %q and GC_DIR %q, want the start's environment (worker, /tmp)", relaunch.Env["GC_TEMPLATE"], relaunch.Env["GC_DIR"])
				}
				if start.message != "" && messageAt < relaunchAt {
					t.Errorf("calls = %#v, want the message %q after the relaunch", sp.Calls, start.message)
				}
			})
		}
	}
}
