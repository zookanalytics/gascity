package worker

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/runtime"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/sessionlog"
)

// newStartCommandHandle builds an un-started session handle plus the persisted
// session bead its startCommand reads, so the equivalence tests can pin the
// exact resume/first-start command string across the WI-6 W3 read swap
// (Manager.GetWithBead -> session.Store.GetPersistedResponse + EnrichInfo).
func newStartCommandHandle(t *testing.T, spec SessionSpec, resume sessionpkg.ProviderResume, command string) (*SessionHandle, *beads.MemStore, sessionpkg.Info) {
	t.Helper()
	store := beads.NewMemStore()
	sp := runtime.NewFake()
	manager := sessionpkg.NewManagerWithOptions(beadstest.Sessions(store), sp, sessionpkg.WithCityPath(t.TempDir()))

	info, err := manager.CreateSession(context.Background(), sessionpkg.CreateOptions{
		BeadOnly:  true,
		Template:  "worker",
		Title:     "Probe",
		Command:   command,
		WorkDir:   t.TempDir(),
		Provider:  spec.Provider,
		Transport: "",
		Resume:    resume,
	})
	if err != nil {
		t.Fatalf("CreateBeadOnly: %v", err)
	}

	spec.ID = info.ID
	handle, err := NewSessionHandle(SessionHandleConfig{
		Manager: manager,
		Session: spec,
	})
	if err != nil {
		t.Fatalf("NewSessionHandle: %v", err)
	}
	return handle, store, info
}

// TestStartCommandFirstProviderSessionStart pins the exact first-start command
// string: a start-pending bead with a session-id flag and a session key that
// has not yet been started (no creation_complete_at, no started_config_hash)
// resolves to `command <flag> <key>`. This is the exact-string behavior the W3
// brief flags — a wrong State source (normalized vs MetadataState) would break
// first-start detection, so it is pinned before the read swap.
func TestStartCommandFirstProviderSessionStart(t *testing.T) {
	handle, _, info := newStartCommandHandle(t,
		SessionSpec{
			Template: "worker",
			Command:  "mycmd",
			Provider: "legacy-provider",
			Resume:   sessionpkg.ProviderResume{SessionIDFlag: "--session-id"},
		},
		sessionpkg.ProviderResume{SessionIDFlag: "--session-id"},
		"mycmd",
	)

	got, err := handle.startCommand(info.ID)
	if err != nil {
		t.Fatalf("startCommand: %v", err)
	}
	want := "mycmd --session-id " + info.SessionKey
	if got != want {
		t.Fatalf("startCommand() = %q, want %q", got, want)
	}
	if info.SessionKey == "" {
		t.Fatal("fixture SessionKey is empty; first-start branch requires a generated key")
	}
}

// A first start runs the handle's resolved command, as a resume does. The stored
// one is the template a deferred create persisted, without the session's options.
func TestStartCommandFirstStartUsesResolvedCommand(t *testing.T) {
	resume := sessionpkg.ProviderResume{SessionIDFlag: "--session-id"}
	handle, _, info := newStartCommandHandle(t,
		SessionSpec{Template: "worker", Command: "mycmd --plan", Provider: "legacy-provider", Resume: resume}, resume, "mycmd")

	got, err := handle.startCommand(info.ID)
	if want := "mycmd --plan --session-id " + info.SessionKey; err != nil || got != want {
		t.Fatalf("startCommand() = %q, %v, want %q", got, err, want)
	}
	if got := handle.runtimeHints().FreshCommand; got != "mycmd --plan" {
		t.Errorf("a retry of the start launches %q, want the resolved command too", got)
	}
}

// TestStartCommandFirstStartOffWithStartedConfigHash pins that a present
// started_config_hash flips first-start detection off, dropping the session-id
// launch form for the resume form. firstProviderSessionStart reads the hash
// from bead metadata, so this guards the pr.Metadata read after the swap.
func TestStartCommandFirstStartOffWithStartedConfigHash(t *testing.T) {
	handle, store, info := newStartCommandHandle(t,
		SessionSpec{
			Template: "worker",
			Command:  "mycmd",
			Provider: "legacy-provider",
			Resume:   sessionpkg.ProviderResume{SessionIDFlag: "--session-id"},
		},
		sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
		"mycmd",
	)
	if err := store.SetMetadata(info.ID, "started_config_hash", "hash-abc"); err != nil {
		t.Fatalf("SetMetadata(started_config_hash): %v", err)
	}

	got, err := handle.startCommand(info.ID)
	if err != nil {
		t.Fatalf("startCommand: %v", err)
	}
	// Resume form (flag style), not the first-start `<cmd> --session-id <key>`.
	want := "mycmd --resume " + info.SessionKey
	if got != want {
		t.Fatalf("startCommand() = %q, want %q", got, want)
	}
}

// TestStartCommandFirstStartOffWithCreationComplete pins the other
// first-start-off branch: a present creation_complete_at also drops to the
// resume form.
func TestStartCommandFirstStartOffWithCreationComplete(t *testing.T) {
	handle, store, info := newStartCommandHandle(t,
		SessionSpec{
			Template: "worker",
			Command:  "mycmd",
			Provider: "legacy-provider",
			Resume:   sessionpkg.ProviderResume{SessionIDFlag: "--session-id"},
		},
		sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
		"mycmd",
	)
	if err := store.SetMetadata(info.ID, "creation_complete_at", "2026-01-01T00:00:00Z"); err != nil {
		t.Fatalf("SetMetadata(creation_complete_at): %v", err)
	}

	got, err := handle.startCommand(info.ID)
	if err != nil {
		t.Fatalf("startCommand: %v", err)
	}
	want := "mycmd --resume " + info.SessionKey
	if got != want {
		t.Fatalf("startCommand() = %q, want %q", got, want)
	}
}

// TestStartCommandResumeUsesSpecOverrides pins that the resume branch layers the
// handle-spec resume overrides over the persisted Info before building the
// resume command — the exact-string resume flags the brief calls out.
func TestStartCommandResumeUsesSpecOverrides(t *testing.T) {
	handle, store, info := newStartCommandHandle(t,
		SessionSpec{
			Template: "worker",
			Command:  "spec-cmd",
			Provider: "legacy-provider",
			Resume:   sessionpkg.ProviderResume{ResumeFlag: "--spec-resume", SessionIDFlag: "--session-id"},
		},
		sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
		"bead-cmd",
	)
	if err := store.SetMetadata(info.ID, "started_config_hash", "hash-abc"); err != nil {
		t.Fatalf("SetMetadata(started_config_hash): %v", err)
	}

	got, err := handle.startCommand(info.ID)
	if err != nil {
		t.Fatalf("startCommand: %v", err)
	}
	// Spec Command ("spec-cmd") and ResumeFlag ("--spec-resume") override the
	// persisted bead-cmd/--resume; SessionKey comes from the persisted bead.
	want := "spec-cmd --spec-resume " + info.SessionKey
	if got != want {
		t.Fatalf("startCommand() = %q, want %q", got, want)
	}
}

func TestStartCommandStaleResumeKey(t *testing.T) {
	tests := []struct {
		name       string
		provider   string
		transcript bool
		wantFlag   string
	}{
		{name: "probeable transcript absent", provider: "claude", wantFlag: "--session-id"},
		{name: "probeable transcript present", provider: "claude", transcript: true, wantFlag: "--resume"},
		{name: "provider not probeable", provider: "legacy-provider", wantFlag: "--resume"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			handle, store, info := newStartCommandHandle(t,
				SessionSpec{
					Template: "worker",
					Command:  "mycmd",
					Provider: tt.provider,
					Resume: sessionpkg.ProviderResume{
						ResumeFlag:    "--resume",
						SessionIDFlag: "--session-id",
					},
				},
				sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
				"mycmd",
			)
			handle.adapter.SearchPaths = []string{root}
			// A restart handoff leaves the row past its first start with no
			// committed conversation.
			if err := store.SetMetadata(info.ID, "creation_complete_at", "2026-01-01T00:00:00Z"); err != nil {
				t.Fatalf("SetMetadata(creation_complete_at): %v", err)
			}
			if tt.transcript {
				dir := filepath.Join(root, sessionlog.ProjectSlug(info.WorkDir))
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatalf("MkdirAll: %v", err)
				}
				if err := os.WriteFile(filepath.Join(dir, info.SessionKey+".jsonl"), []byte("{}\n"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			}

			got, err := handle.startCommand(info.ID)
			if err != nil {
				t.Fatalf("startCommand: %v", err)
			}
			want := "mycmd " + tt.wantFlag + " " + info.SessionKey
			if got != want {
				t.Fatalf("startCommand() = %q, want %q", got, want)
			}
		})
	}
}

func TestStartCommandClaudeConfigDir(t *testing.T) {
	tests := []struct {
		name       string
		configDir  func(string) string
		transcript bool
		wantFlag   string
	}{
		{name: "absolute transcript present", configDir: func(root string) string { return filepath.Join(root, "claude") }, transcript: true, wantFlag: "--resume"},
		{name: "absolute transcript absent", configDir: func(root string) string { return filepath.Join(root, "claude") }, wantFlag: "--session-id"},
		{name: "relative transcript present", configDir: func(string) string { return "claude" }, transcript: true, wantFlag: "--session-id"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			root := t.TempDir()
			t.Chdir(root)
			configDir := tt.configDir(root)
			handle, store, info := newStartCommandHandle(t,
				SessionSpec{
					Template: "worker",
					Command:  "mycmd",
					Provider: "claude",
					Env:      map[string]string{"CLAUDE_CONFIG_DIR": "  " + configDir + "  "},
					Resume: sessionpkg.ProviderResume{
						ResumeFlag:    "--resume",
						SessionIDFlag: "--session-id",
					},
				},
				sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"},
				"mycmd",
			)
			handle.adapter.SearchPaths = []string{t.TempDir()}
			// A restart handoff leaves the row past its first start with no
			// committed conversation.
			if err := store.SetMetadata(info.ID, "creation_complete_at", "2026-01-01T00:00:00Z"); err != nil {
				t.Fatalf("SetMetadata(creation_complete_at): %v", err)
			}
			if tt.transcript {
				dir := filepath.Join(configDir, "projects", sessionlog.ProjectSlug(info.WorkDir))
				if err := os.MkdirAll(dir, 0o755); err != nil {
					t.Fatalf("MkdirAll: %v", err)
				}
				if err := os.WriteFile(filepath.Join(dir, info.SessionKey+".jsonl"), []byte("{}\n"), 0o600); err != nil {
					t.Fatalf("WriteFile: %v", err)
				}
			}

			got, err := handle.startCommand(info.ID)
			if err != nil {
				t.Fatalf("startCommand: %v", err)
			}
			want := "mycmd " + tt.wantFlag + " " + info.SessionKey
			if got != want {
				t.Fatalf("startCommand() = %q, want %q", got, want)
			}
		})
	}
}

func TestStartCommandWithSessionIDRequiresCommand(t *testing.T) {
	_, err := startCommandWithSessionID(sessionpkg.Info{}, SessionSpec{})
	want := "worker handle configuration is invalid: command is required to start session"
	if err == nil || err.Error() != want {
		t.Fatalf("startCommandWithSessionID() error = %v, want %q", err, want)
	}
}

// A handle's start marks the hints it hands the session Manager as beginning
// a conversation (runtime.Config.BeginsConversation) exactly when its start
// command does not resume the session's own conversation, so the Manager's
// launch hook reads a start as continuing a conversation exactly when the
// handle resumes it.
func TestHandleStartBeginsAConversationExactlyWhenItDoesNotResume(t *testing.T) {
	for _, tc := range []struct {
		name   string
		resume sessionpkg.ProviderResume
		meta   map[string]string
		want   string // the launched command, KEY standing for the row's session key
		begins bool
	}{
		{name: "a first start under the stored key", resume: sessionpkg.ProviderResume{SessionIDFlag: "--session-id"}, want: "mycmd --session-id KEY", begins: true},
		{name: "a resume by flag", resume: sessionpkg.ProviderResume{ResumeFlag: "--resume", SessionIDFlag: "--session-id"}, meta: map[string]string{"started_config_hash": "h"}, want: "mycmd --resume KEY"},
		{name: "a resume by command", resume: sessionpkg.ProviderResume{ResumeCommand: "mycmd resume {{.SessionKey}}"}, meta: map[string]string{"started_config_hash": "h", "session_key": "k-1"}, want: "mycmd resume KEY"},
		{name: "a start with no way to resume", resume: sessionpkg.ProviderResume{SessionIDFlag: "--session-id"}, meta: map[string]string{"started_config_hash": "h"}, want: "mycmd", begins: true},
		{name: "a start whose key was cleared", resume: sessionpkg.ProviderResume{ResumeFlag: "--resume"}, meta: map[string]string{"started_config_hash": "h", "session_key": ""}, want: "mycmd", begins: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cityPath := t.TempDir()
			store := beads.NewMemStore()
			sp := runtime.NewFake()
			var begins []bool
			manager := sessionpkg.NewManagerWithOptions(beadstest.Sessions(store), sp, sessionpkg.WithCityPath(cityPath),
				sessionpkg.WithStaleKeyDetectionWaiter(func(context.Context, string) error { return nil }),
				sessionpkg.WithLaunchHints(func(_ context.Context, _ sessionpkg.Info, _ sessionpkg.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
					begins = append(begins, hints.BeginsConversation)
					return hints, nil
				}))
			info, err := manager.CreateSession(context.Background(), sessionpkg.CreateOptions{BeadOnly: true, Template: "worker", Command: "mycmd", WorkDir: t.TempDir(), Provider: "legacy-provider", Resume: tc.resume})
			if err != nil {
				t.Fatalf("CreateSession: %v", err)
			}
			for k, v := range tc.meta {
				if err := store.SetMetadata(info.ID, k, v); err != nil {
					t.Fatalf("SetMetadata(%s): %v", k, err)
				}
			}
			handle, err := NewSessionHandle(SessionHandleConfig{Manager: manager, Session: SessionSpec{ID: info.ID, Template: "worker", Command: "mycmd", Provider: "legacy-provider", Resume: tc.resume}})
			if err != nil {
				t.Fatalf("NewSessionHandle: %v", err)
			}
			city, err := sessionpkg.NewCityDir(cityPath)
			if err != nil {
				t.Fatalf("NewCityDir: %v", err)
			}
			if err := handle.Start(context.Background(), sessionpkg.Actor{Kind: sessionpkg.ActorOperator, City: city}); err != nil {
				t.Fatalf("Start: %v", err)
			}
			b, err := store.Get(info.ID)
			if err != nil {
				t.Fatalf("Get: %v", err)
			}
			launched := ""
			for _, call := range sp.Calls {
				if call.Method == "Start" {
					launched = call.Config.Command
				}
			}
			if want := strings.ReplaceAll(tc.want, "KEY", b.Metadata["session_key"]); launched != want {
				t.Errorf("launched %q, want %q", launched, want)
			}
			if len(begins) != 1 || begins[0] != tc.begins {
				t.Errorf("launch hook saw BeginsConversation %v, want [%t]", begins, tc.begins)
			}
		})
	}
}
