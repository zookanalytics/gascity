package api

import (
	"context"
	"testing"

	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
)

// launchPlanningState is a fakeState that settles session launches with
// settle, or leaves their hints as they are when settle is nil, and records
// the sessions it was asked about and whether each launch began a
// conversation.
type launchPlanningState struct {
	*fakeState
	asked  []string
	begins []bool
	settle func(session.Info, runtime.Config) runtime.Config
}

func (s *launchPlanningState) PlanSessionLaunch(_ context.Context, info session.Info, _ session.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
	s.asked = append(s.asked, info.ID)
	s.begins = append(s.begins, hints.BeginsConversation)
	if s.settle != nil {
		hints = s.settle(info, hints)
	}
	return hints, nil
}

// The API's worker factories launch the session Manager's own starts with
// the State's SessionLaunchPlanner, and with each handle's hints as they are
// when the State has none.
func TestWorkerFactoryLaunchHintsAreTheStatesLaunchPlanner(t *testing.T) {
	planning := &launchPlanningState{fakeState: newFakeState(t)}
	hook := (&Server{state: planning}).launchHints()
	if hook == nil {
		t.Fatal("launchHints() = nil for a State that plans launches")
	}
	if _, err := hook(context.Background(), session.Info{ID: "gc-1"}, session.PersistedResponse{}, runtime.Config{}); err != nil || len(planning.asked) != 1 || planning.asked[0] != "gc-1" {
		t.Fatalf("hook asked the State about %v (err %v), want [gc-1]", planning.asked, err)
	}
	if hook := (&Server{state: newFakeState(t)}).launchHints(); hook != nil {
		t.Fatal("launchHints() is set for a State that does not plan launches")
	}
}

// TestMaterializedNamedSessionSettlesItsLaunchThroughTheStatesPlanner pins
// the API's materialization of an on-demand named session at its first
// reference, a create that starts the session it creates, on each channel:
// the API's worker factory installs the State's launch planner, which is
// asked once, about the created row, as a launch that begins a conversation,
// and the new conversation launches with what it returns. The row records
// the conversation as begun with the prompt in its system prompt exactly when
// the launch passed the system prompt file. What the controller's planner
// returns for such a launch is the controller's fresh start
// (cmd/gc TestAPILaunchPlannerBeginsAConversationAsTheControllerStartsIt).
func TestMaterializedNamedSessionSettlesItsLaunchThroughTheStatesPlanner(t *testing.T) {
	for _, channel := range []struct {
		name   string
		normal bool
	}{{name: "system-prompt channel"}, {name: "normal-prompt channel", normal: true}} {
		t.Run(channel.name, func(t *testing.T) {
			fs := newSessionFakeState(t)
			fs.cfg.Providers["test-agent"] = config.ProviderSpec{DisplayName: "Test Agent", ResumeFlag: "--resume", SessionIDFlag: "--session-id"}
			planning := &launchPlanningState{fakeState: fs, settle: func(info session.Info, hints runtime.Config) runtime.Config {
				if channel.normal {
					hints.Nudge = "[city] worker\n\nROLE\n\n---\n\nopening text for " + info.ID
					return hints
				}
				hints.Nudge = "[city] worker\n\nopening text for " + info.ID
				hints.SystemPrompt, hints.SystemPromptFileFlag = "ROLE", "--append-system-prompt-file"
				return hints
			}}
			srv := New(planning)
			spec, ok, err := srv.findNamedSessionSpecForTarget("myrig/worker")
			if err != nil || !ok {
				t.Fatalf("findNamedSessionSpecForTarget = %v, %v; want the configured named session", ok, err)
			}
			id, err := srv.materializeNamedSession(beadstest.Sessions(fs.cityBeadStore), spec)
			if err != nil {
				t.Fatalf("materializeNamedSession: %v", err)
			}
			if len(planning.asked) != 1 || planning.asked[0] != id || !planning.begins[0] {
				t.Fatalf("the planner was asked about %v, beginning a conversation %v; want %s, once, beginning one", planning.asked, planning.begins, id)
			}
			b, err := fs.cityBeadStore.Get(id)
			if err != nil {
				t.Fatalf("Get(%s): %v", id, err)
			}
			var launch *runtime.Config
			for i, call := range fs.sp.Calls {
				if call.Method == "Start" && call.Name == b.Metadata["session_name"] {
					launch = &fs.sp.Calls[i].Config
				}
			}
			if launch == nil {
				t.Fatalf("calls = %#v, want a Start of %s", fs.sp.Calls, b.Metadata["session_name"])
			}
			want := planning.settle(session.Info{ID: id}, runtime.Config{})
			if launch.Nudge != want.Nudge || launch.SystemPrompt != want.SystemPrompt || launch.SystemPromptFileFlag != want.SystemPromptFileFlag {
				t.Errorf("launch sends nudge %q, system prompt %q via %q; want the planner's %q, %q via %q", launch.Nudge, launch.SystemPrompt, launch.SystemPromptFileFlag, want.Nudge, want.SystemPrompt, want.SystemPromptFileFlag)
			}
			key, record := b.Metadata["session_key"], b.Metadata[session.SystemPromptSessionKeyMetadataKey]
			if key == "" {
				t.Fatal("test setup: the create minted no session key")
			}
			if wantRecord := map[bool]string{false: key, true: ""}[channel.normal]; record != wantRecord {
				t.Errorf("row records system prompt conversation %q, want %q", record, wantRecord)
			}
		})
	}
}
