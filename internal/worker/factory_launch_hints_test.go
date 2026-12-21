package worker

import (
	"context"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/runtime"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
)

// FactoryConfig.LaunchHints reaches the factory's session manager: a start
// of the manager's own that launches a session's runtime launches with the
// hints it returns.
func TestFactoryThreadsLaunchHintsToTheManager(t *testing.T) {
	cityPath := t.TempDir()
	sp := runtime.NewFake()
	var asked []string
	factory, err := NewFactory(FactoryConfig{CityPath: cityPath, Store: beads.NewMemStore(), Provider: sp, LaunchHints: func(_ context.Context, info sessionpkg.Info, _ sessionpkg.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
		asked = append(asked, info.ID)
		hints.Nudge = "opening text"
		return hints, nil
	}})
	if err != nil {
		t.Fatalf("NewFactory: %v", err)
	}
	ctx := context.Background()
	info, err := factory.manager.CreateSession(ctx, sessionpkg.CreateOptions{Template: "helper", Command: "claude", WorkDir: t.TempDir(), Provider: "claude", ExtraMeta: map[string]string{"session_origin": "manual"}})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	city, err := sessionpkg.NewCityDir(cityPath)
	if err != nil {
		t.Fatalf("NewCityDir: %v", err)
	}
	actor := sessionpkg.Actor{Kind: sessionpkg.ActorOperator, City: city}
	if err := factory.manager.Suspend(ctx, actor, info.ID, false); err != nil {
		t.Fatalf("Suspend: %v", err)
	}
	if err := factory.manager.Start(ctx, actor, info.ID, sessionpkg.BuildResumeCommand(info), runtime.Config{WorkDir: info.WorkDir}); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if len(asked) != 1 || asked[0] != info.ID {
		t.Fatalf("LaunchHints asked about %v, want [%s]", asked, info.ID)
	}
	var launched []string
	for _, call := range sp.Calls {
		if call.Method == "Start" && call.Name == info.SessionName {
			launched = append(launched, call.Config.Nudge)
		}
	}
	if n := len(launched); n == 0 || launched[n-1] != "opening text" {
		t.Fatalf("launches' first turns = %q, want the resume to type the hook's %q", launched, "opening text")
	}
}
