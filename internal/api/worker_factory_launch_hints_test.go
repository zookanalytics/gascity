package api

import (
	"context"
	"testing"

	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
)

// launchPlanningState is a fakeState that settles session launches.
type launchPlanningState struct {
	*fakeState
	asked []string
}

func (s *launchPlanningState) PlanSessionLaunch(_ context.Context, info session.Info, _ session.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
	s.asked = append(s.asked, info.ID)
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
