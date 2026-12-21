package session

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/runtime"
)

// launchHintsRecorder is a LaunchHints that settles a launch's first turn as
// its own opening text and records the sessions it was asked about and
// whether each launch began a conversation.
type launchHintsRecorder struct {
	asked  []string
	begins []bool
	err    error
}

func (r *launchHintsRecorder) hints(_ context.Context, info Info, _ PersistedResponse, hints runtime.Config) (runtime.Config, error) {
	r.asked = append(r.asked, info.ID)
	r.begins = append(r.begins, hints.BeginsConversation)
	if r.err != nil {
		return runtime.Config{}, r.err
	}
	hints.Nudge = "opening text for " + info.ID
	return hints, nil
}

// suspendedLaunchHintsSession is a session created and then suspended under a
// Manager whose LaunchHints is rec, with the fake's calls and rec's record
// cleared. The create's own start asked rec once
// (TestCreateSessionSettlesItsLaunchThroughLaunchHints).
func suspendedLaunchHintsSession(t *testing.T, rec *launchHintsRecorder) (*Manager, *runtime.Fake, Info) {
	t.Helper()
	sp := runtime.NewFake()
	mgr := newTestManager(t, beads.NewMemStore(), sp, WithLaunchHints(rec.hints))
	info, err := mgr.CreateSession(context.Background(), CreateOptions{Template: "helper", Command: "claude", WorkDir: "/tmp", Provider: "claude", ExtraMeta: map[string]string{"session_origin": "manual"}})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	if err := mgr.Suspend(context.Background(), testActor(mgr, ActorOperator), info.ID, false); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	sp.Calls = nil
	rec.asked, rec.begins = nil, nil
	return mgr, sp, info
}

// TestCreateSessionSettlesItsLaunchThroughLaunchHints pins the session
// Manager's create that starts the session it creates: it asks its
// LaunchHints once, about the row it created, with the create's hints marked
// as beginning a conversation, and launches with what the hook returns. A
// launch that passes the system prompt file records the new conversation's
// key as begun with the prompt in its system prompt, and one that does not
// records none. A hook's error refuses the create before anything launches
// and rolls it back.
func TestCreateSessionSettlesItsLaunchThroughLaunchHints(t *testing.T) {
	for _, tc := range []struct {
		name         string
		systemPrompt bool
		refuse       bool
	}{
		{name: "a launch that passes the system prompt file", systemPrompt: true},
		{name: "a launch that types its prompt"},
		{name: "a launch the hook refuses", refuse: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := beads.NewMemStore()
			sp := runtime.NewFake()
			var asked []Info
			var begins []bool
			refusal := errors.New("the nudge does not render")
			hook := func(_ context.Context, info Info, _ PersistedResponse, hints runtime.Config) (runtime.Config, error) {
				asked = append(asked, info)
				begins = append(begins, hints.BeginsConversation)
				if tc.refuse {
					return runtime.Config{}, refusal
				}
				hints.Nudge = "opening text for " + info.ID
				if tc.systemPrompt {
					hints.SystemPrompt, hints.SystemPromptFileFlag = "# Role", "--append-system-prompt-file"
				}
				return hints, nil
			}
			mgr := newTestManager(t, store, sp, WithLaunchHints(hook))
			info, err := mgr.CreateSession(context.Background(), CreateOptions{
				Template:  "worker",
				Command:   "claude",
				WorkDir:   "/tmp",
				Provider:  "claude",
				Resume:    ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
				ExtraMeta: map[string]string{"session_origin": "manual"},
			})
			if tc.refuse {
				if !errors.Is(err, refusal) {
					t.Fatalf("CreateSession error = %v, want the hook's refusal", err)
				}
				for _, call := range sp.Calls {
					if call.Method == "Start" {
						t.Fatalf("calls = %#v, want nothing launched", sp.Calls)
					}
				}
				if len(asked) != 1 {
					t.Fatalf("LaunchHints asked about %d sessions, want the created one", len(asked))
				}
				b, getErr := store.Get(asked[0].ID)
				if getErr != nil {
					t.Fatalf("Get(%s): %v", asked[0].ID, getErr)
				}
				if b.Status != "closed" {
					t.Errorf("refused create left its row %s, want it rolled back (closed)", b.Status)
				}
				return
			}
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			if len(asked) != 1 || asked[0].ID != info.ID || asked[0].SessionKey != info.SessionKey || !begins[0] {
				t.Fatalf("LaunchHints asked about %d sessions (%+v), beginning a conversation %v; want the created row %s under its key, once, beginning one", len(asked), asked, begins, info.ID)
			}
			var launch *runtime.Config
			for i, call := range sp.Calls {
				if call.Method == "Start" && call.Name == info.SessionName {
					launch = &sp.Calls[i].Config
				}
			}
			if launch == nil {
				t.Fatalf("calls = %#v, want a Start of %s", sp.Calls, info.SessionName)
			}
			if want := "opening text for " + info.ID; launch.Nudge != want {
				t.Errorf("launch's first turn = %q, want the hook's %q", launch.Nudge, want)
			}
			if want := "claude --session-id " + info.SessionKey; launch.Command != want {
				t.Errorf("launch command = %q, want the create's %q", launch.Command, want)
			}
			b, err := store.Get(info.ID)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			want := ""
			if tc.systemPrompt {
				want = info.SessionKey
			}
			if got := b.Metadata[SystemPromptSessionKeyMetadataKey]; got != want {
				t.Errorf("row records system prompt conversation %q, want %q", got, want)
			}
		})
	}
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
	rec := &launchHintsRecorder{}
	mgr, sp, info := suspendedLaunchHintsSession(t, rec)
	rec.err = errors.New("the nudge does not render")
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
// launch that resumes a conversation gets the caller's first turn with
// "+resume" after it, and one that begins a new conversation
// (runtime.Config.BeginsConversation) gets it with "+opening". It records the
// session key each call saw, whether each call began a conversation, and the
// first turn each call was handed.
type relaunchHintsRecorder struct {
	keys   []string
	begins []bool
	handed []string
}

func (r *relaunchHintsRecorder) hints(_ context.Context, info Info, _ PersistedResponse, hints runtime.Config) (runtime.Config, error) {
	r.keys = append(r.keys, info.SessionKey)
	r.begins = append(r.begins, hints.BeginsConversation)
	r.handed = append(r.handed, hints.Nudge)
	if hints.BeginsConversation {
		hints.Nudge += "+opening"
	} else {
		hints.Nudge += "+resume"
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
// launch hook about the session as the recovery left it, under a new session
// key, with the hints the start's caller built and not the ones the first
// settle returned, marked as beginning a conversation. It launches the new
// conversation under that key with what the hook returns, records the
// conversation as begun with the rendered prompt in its system prompt, and
// sends the caller's message after it. Both ways a resume dies at startup
// take the recovery: a Start that reports the death, and a runtime gone by
// the stale-key check.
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
				store := beads.NewMemStore()
				mgr := newTestManager(t, store, sp, WithLaunchHints(rec.hints), WithStaleKeyDetectionWaiter(immediateStaleKeyDetectionWaiter))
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
				// The create's own start asked the hook too
				// (TestCreateSessionSettlesItsLaunchThroughLaunchHints).
				*rec = relaunchHintsRecorder{}
				sp.Calls = nil
				sp.armed = true
				resume := "claude --resume " + info.SessionKey
				caller := runtime.Config{WorkDir: "/tmp", Nudge: "static", SystemPrompt: "# Role", SystemPromptFileFlag: "--append-system-prompt-file"}
				if start.message != "" {
					_, err = mgr.Send(context.Background(), testActor(mgr, ActorOperator), info.ID, start.message, resume, caller)
				} else {
					err = mgr.Attach(context.Background(), testActor(mgr, ActorOperator), info.ID, resume, caller)
				}
				if err != nil {
					t.Fatalf("start: %v", err)
				}
				if want := []string{info.SessionKey, ""}; !slices.Equal(rec.keys, want) {
					t.Fatalf("LaunchHints saw session keys %q, want the resume's, then none, as the clear leaves the row (%q)", rec.keys, want)
				}
				if want := []bool{false, true}; !slices.Equal(rec.begins, want) {
					t.Fatalf("LaunchHints saw launches beginning a conversation %v, want the resume's then the relaunch's %v", rec.begins, want)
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
				newKey := relaunchKey(t, store, info.ID, info.SessionKey)
				if want := "claude --session-id " + newKey; relaunch.Command != want {
					t.Errorf("relaunch command = %q, want a fresh start under the new key (%q)", relaunch.Command, want)
				}
				b, err := store.Get(info.ID)
				if err != nil {
					t.Fatalf("Get: %v", err)
				}
				if b.Metadata[SystemPromptSessionKeyMetadataKey] != newKey {
					t.Errorf("row records system prompt conversation %q, want the relaunch's %q", b.Metadata[SystemPromptSessionKeyMetadataKey], newKey)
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

// TestManagerKeysANewConversationThatHasNoKey pins that one of the Manager's
// own starts that begins a conversation (runtime.Config.BeginsConversation)
// on a row with no session key, whose provider takes a session-id flag,
// mints a key, as the controller's start keys a new conversation: it records
// the key as the row's session_key, launches under it with the flag, and
// records the conversation as begun with the rendered prompt in its system
// prompt, since the launch passes the system prompt file. The start's mint
// records the key, so a start its launch hook refuses leaves the row with
// none. A start whose row has a key, and a resume, launch the command they
// were given.
func TestManagerKeysANewConversationThatHasNoKey(t *testing.T) {
	for _, tc := range []struct {
		name   string
		begins bool
		key    string
		refuse bool
	}{
		{name: "a new conversation with no key", begins: true},
		{name: "a new conversation its launch hook refuses", begins: true, refuse: true},
		{name: "a new conversation with a key", begins: true, key: "k1"},
		{name: "a resume with no key"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := beads.NewMemStore()
			sp := runtime.NewFake()
			opts := []ManagerOption{WithStaleKeyDetectionWaiter(immediateStaleKeyDetectionWaiter)}
			// The hook refuses the start under test, not the create's own.
			refusing := false
			if tc.refuse {
				opts = append(opts, WithLaunchHints(func(_ context.Context, _ Info, _ PersistedResponse, hints runtime.Config) (runtime.Config, error) {
					if refusing {
						return runtime.Config{}, errors.New("refused")
					}
					return hints, nil
				}))
			}
			mgr := newTestManager(t, store, sp, opts...)
			info, err := mgr.CreateSession(context.Background(), CreateOptions{
				Template:  "worker",
				Command:   "claude",
				WorkDir:   "/tmp",
				Provider:  "claude",
				Resume:    ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
				ExtraMeta: map[string]string{"session_origin": "manual"},
			})
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			if err := store.SetMetadata(info.ID, "session_key", tc.key); err != nil {
				t.Fatalf("SetMetadata(session_key): %v", err)
			}
			if err := mgr.Suspend(context.Background(), testActor(mgr, ActorOperator), info.ID, false); err != nil {
				t.Fatalf("Suspend: %v", err)
			}
			refusing = tc.refuse
			sp.Calls = nil
			command := "claude"
			if tc.key != "" {
				command += " --session-id " + tc.key
			}
			hints := runtime.Config{WorkDir: "/tmp", SystemPrompt: "# Role", SystemPromptFileFlag: "--append-system-prompt-file", BeginsConversation: tc.begins}
			err = mgr.Start(context.Background(), testActor(mgr, ActorOperator), info.ID, command, hints)
			if tc.refuse != (err != nil) {
				t.Fatalf("Start: %v, want a refusal %v", err, tc.refuse)
			}
			launched := ""
			for _, call := range sp.Calls {
				if call.Method == "Start" && call.Name == info.SessionName {
					launched = call.Config.Command
				}
			}
			b, err := store.Get(info.ID)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			key, record := b.Metadata["session_key"], b.Metadata[SystemPromptSessionKeyMetadataKey]
			switch {
			case tc.refuse:
				if key != "" || launched != "" || record != "" {
					t.Errorf("launched %q, row key %q, record %q; want nothing launched and no key or record", launched, key, record)
				}
			case tc.begins && tc.key == "":
				if key == "" || launched != "claude --session-id "+key || record != key {
					t.Errorf("launched %q, row key %q, record %q; want a minted key, launched under it and recorded", launched, key, record)
				}
			case tc.begins:
				if key != tc.key || launched != command || record != tc.key {
					t.Errorf("launched %q, row key %q, record %q; want %q under the row's key %q, recorded", launched, key, record, command, tc.key)
				}
			default:
				if key != "" || launched != command || record != "" {
					t.Errorf("launched %q, row key %q, record %q; want %q with no key and no record", launched, key, record, command)
				}
			}
		})
	}
}

// relaunchKey is the session key the row records for the new conversation a
// Manager start's stale-key relaunch began (keyNewConversation), which the
// relaunch's mint records. It fails t when the row records no key, or still
// records stale.
func relaunchKey(t *testing.T, store beads.Store, id, stale string) string {
	t.Helper()
	b, err := store.Get(id)
	if err != nil {
		t.Fatalf("Get bead: %v", err)
	}
	key := b.Metadata["session_key"]
	if key == "" || key == stale {
		t.Fatalf("session_key = %q, want a new key for the relaunch's conversation, not %q", key, stale)
	}
	return key
}
