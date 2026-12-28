package tmux

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/runtime"
)

// Start's create sets remain-on-exit in new-session's own tmux command list,
// the argv list and the staged list a secret takes alike, so tmux keeps the
// pane of an agent that exits at once. It runs ahead of the program-status
// capture arm's commands, so an arm command that fails cannot skip it.
func TestCreateSessionSetsRemainOnExitInNewSessionList(t *testing.T) {
	rec := &stagedRecorder{fakeExecutor: &fakeExecutor{}}
	tm := NewTmux()
	tm.exec = rec
	ops := newTmuxStartOps(tm, "", 0, runtime.Config{}, true)

	if err := ops.createSession("gc-roe", "/w", "claude", map[string]string{"GC_RIG": "r"}); err != nil {
		t.Fatalf("createSession: %v", err)
	}
	wantArgv := append([]string{"-u"}, tmuxArgvList([][]string{
		{"new-session", "-d", "-P", "-F", "#{pane_id}", "-s", "gc-roe", "-c", "/w", "-e", "GC_RIG=r", "claude"},
		{"set-option", "-t", "=gc-roe:", "remain-on-exit", "on"},
	})...)
	if len(rec.calls) == 0 || !slices.Equal(rec.calls[0], wantArgv) {
		t.Fatalf("argv create\n got %q\nwant %q", rec.calls, wantArgv)
	}

	if err := ops.createSession("gc-roe-secret", "/w", "claude", map[string]string{testSecretKey: testSecret}); err != nil {
		t.Fatalf("createSession with a secret: %v", err)
	}
	wantLine := `'new-session' '-d' '-P' '-F' '#{pane_id}' '-s' 'gc-roe-secret' '-c' '/w' '-e' '` + testSecretKey + `=` + testSecret + `' 'claude' ; ` +
		`'set-option' '-t' '=gc-roe-secret:' 'remain-on-exit' 'on'`
	if len(rec.staged) != 1 || rec.staged[0] != wantLine {
		t.Fatalf("staged create %q, want exactly %q", rec.staged, wantLine)
	}

	armedTm, armedRec, _, _ := captureTestTmux(t)
	armedRec.outs = []string{"%3"}
	armed := newTmuxStartOps(armedTm, "", 0, runtime.Config{ProgramStatus: runtime.ProgramStatusArm{Capture: true}}, true)
	if err := armed.createSession("gc-roe-armed", "/w", "codex", map[string]string{"GC_RIG": "r"}); err != nil {
		t.Fatalf("armed createSession: %v", err)
	}
	if len(armedRec.calls) == 0 {
		t.Fatal("armed createSession ran no tmux command")
	}
	create := armedRec.calls[0]
	i := slices.Index(create, programTapOption)
	if i < 0 || i+1 >= len(create) {
		t.Fatalf("armed create did not arm: %q", create)
	}
	r := strings.TrimSuffix(create[i+1], ".#{pane_id}")
	wantArmed := append([]string{"-u"}, tmuxArgvList([][]string{
		{"new-session", "-d", "-P", "-F", "#{pane_id}", "-s", "gc-roe-armed", "-c", "/w", "-e", "GC_RIG=r", "codex"},
		{"set-option", "-t", "=gc-roe-armed:", "remain-on-exit", "on"},
		{"set-option", "-p", "-F", "-t", "=gc-roe-armed:", programTapOption, r + ".#{pane_id}"},
		{"pipe-pane", "-O", "-t", "=gc-roe-armed:", wantTapCommand(r, "")},
	})...)
	if !slices.Equal(create, wantArmed) {
		t.Fatalf("armed create\n got %q\nwant %q", create, wantArmed)
	}
}

// remain-on-exit failing after new-session printed its pane id leaves the
// session created: the create goes on as for any session and logs the
// failure. A list that failed before printing a pane id created nothing, and
// its error comes back unchanged, so a held name still reads ErrSessionExists.
func TestCreateSessionRemainOnExitFailureStillCreates(t *testing.T) {
	rec := &stagedRecorder{fakeExecutor: &fakeExecutor{}}
	tm := NewTmux()
	tm.exec = rec
	warnings := captureWarnings(t)
	ops := newTmuxStartOps(tm, "", 0, runtime.Config{}, true)

	rec.errs = []error{&tmuxOutputError{Stdout: "%9", Err: errors.New("tmux new-session: invalid option: remain-on-exit")}}
	if err := ops.createSession("gc-roe-fail", "/w", "claude", map[string]string{"GC_RIG": "r"}); err != nil {
		t.Fatalf("createSession with a failed remain-on-exit = %v, want nil (the session exists)", err)
	}
	marked := false
	for _, c := range rec.calls[1:] {
		marked = marked || strings.Contains(strings.Join(c, " "), "set-option -p -F -t %9 "+agentPaneOption)
	}
	if !marked {
		t.Fatalf("agent pane %%9 not marked after a partial create; calls %q", rec.calls)
	}
	if !strings.Contains(warnings.String(), "gc-roe-fail") || !strings.Contains(warnings.String(), "invalid option") {
		t.Fatalf("remain-on-exit failure not logged: %q", warnings.String())
	}

	rec.calls, rec.errs, rec.idx = nil, []error{ErrSessionExists}, 0
	if err := ops.createSession("gc-roe-dup", "/w", "claude", map[string]string{"GC_RIG": "r"}); !errors.Is(err, ErrSessionExists) {
		t.Fatalf("createSession of a held name = %v, want ErrSessionExists", err)
	}
	if len(rec.calls) != 1 {
		t.Fatalf("calls after a failed create: %q", rec.calls)
	}
}
