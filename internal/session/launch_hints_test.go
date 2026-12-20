package session

import (
	"context"
	"errors"
	"slices"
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
