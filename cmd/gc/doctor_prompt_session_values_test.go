package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/doctor"
)

// TestPromptSessionValuesCheck pins the check's verdicts: an agent that runs
// more than one session and whose prompt rides the system prompt is reported,
// naming the value, when its template renders a value that differs between
// its sessions as their launches resolve them; an agent with one session
// identity, one whose template renders only values every session shares, and
// one whose prompt stays in the first turn are not.
func TestPromptSessionValuesCheck(t *testing.T) {
	clearPromptDeliveryBudgetEnv(t)
	off := ""
	switchedOff := config.BuiltinProviderAlias("claude")
	switchedOff.SystemPromptFileFlag = &off
	for _, tc := range []struct {
		name, template, workDir string
		maxActive               *int
		spec                    config.ProviderSpec
		wantNamed               []string
	}{
		{name: "a pool naming the session's agent", template: "You are {{ .AgentName }}.", spec: config.BuiltinProviderAlias("claude"), wantNamed: []string{"AgentName"}},
		{name: "a pool naming its instance and work dir", template: "{{ .TemplateName }} works in {{ .WorkDir }}.", workDir: ".gc/worktrees/{{ .AgentBase }}", spec: config.BuiltinProviderAlias("claude"), wantNamed: []string{"TemplateName", "WorkDir"}},
		{name: "a pool whose sessions share a work dir", template: "Work in {{ .WorkDir }}.", spec: config.BuiltinProviderAlias("claude")},
		{name: "a pool rendering only shared values", template: "City {{ .CityRoot }}, rig {{ .RigName }}.", spec: config.BuiltinProviderAlias("claude")},
		{name: "a singleton naming its agent", template: "You are {{ .AgentName }}.", maxActive: intPtr(1), spec: config.BuiltinProviderAlias("claude")},
		{name: "a pool whose prompt stays in the first turn", template: "You are {{ .AgentName }}.", spec: switchedOff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cityPath := t.TempDir()
			tmpl := writePromptFile(t, cityPath, "prompts/worker.template.md", tc.template)
			cfg := &config.City{
				Workspace: config.Workspace{Name: "demo"},
				Agents:    []config.Agent{{Name: "worker", Provider: "claude", Session: "tmux", PromptTemplate: tmpl, WorkDir: tc.workDir, MaxActiveSessions: tc.maxActive}},
				Providers: map[string]config.ProviderSpec{"claude": tc.spec},
			}
			lookPath := func(name string) (string, error) { return "/usr/bin/" + name, nil }
			res := newPromptSessionValuesDoctorCheck(cityPath, cfg, lookPath).Run(&doctor.CheckContext{CityPath: cityPath})
			if len(tc.wantNamed) == 0 {
				if res.Status != doctor.StatusOK {
					t.Fatalf("status = %v, want OK; message=%q details=%v", res.Status, res.Message, res.Details)
				}
				return
			}
			if res.Status != doctor.StatusWarning || len(res.Details) != 1 {
				t.Fatalf("status = %v with details %v, want one warning", res.Status, res.Details)
			}
			want := "renders " + strings.Join(tc.wantNamed, ", ") + ", which belongs in the agent's nudge"
			if !strings.Contains(res.Details[0], want) || !strings.HasPrefix(res.Details[0], "worker: ") {
				t.Fatalf("detail %q, want it to name worker and contain %q", res.Details[0], want)
			}

			var stderr bytes.Buffer
			resolved, err := config.ResolveProvider(&cfg.Agents[0], &cfg.Workspace, cfg.Providers, lookPath)
			if err != nil {
				t.Fatalf("ResolveProvider: %v", err)
			}
			reportPromptSessionValues(cityPath, "demo", cfg, &cfg.Agents[0], resolved, &stderr)
			if got := stderr.String(); got != "gc prime: warning: "+res.Details[0]+"\n" {
				t.Fatalf("gc prime --strict report = %q, want the check's detail %q", got, res.Details[0])
			}
		})
	}
}
