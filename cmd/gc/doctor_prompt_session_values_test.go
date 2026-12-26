package main

import (
	"bytes"
	"regexp"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/doctor"
)

// TestPromptSessionValuesCheck pins the check's verdicts: an agent with more
// than one session identity, a pool or a singleton that several named sessions
// back, and whose prompt rides the system prompt is reported, naming the value
// and what takes its place, when its template renders a value that differs
// between its sessions as their launches resolve them; an agent with one
// session identity, one whose template renders only values every session
// shares, and one whose prompt stays in the first turn are not.
func TestPromptSessionValuesCheck(t *testing.T) {
	clearPromptDeliveryBudgetEnv(t)
	off := ""
	switchedOff := config.BuiltinProviderAlias("claude")
	switchedOff.SystemPromptFileFlag = &off
	for _, tc := range []struct {
		name, template, workDir, workQuery string
		maxActive                          *int
		named                              []config.NamedSession
		spec                               config.ProviderSpec
		wantNamed                          []string
		// wantInstead is the sentence the detail gives for each named value.
		wantInstead []string
	}{
		{
			name: "a pool naming the session's agent", template: "You are {{ .AgentName }}.", spec: config.BuiltinProviderAlias("claude"),
			wantNamed:   []string{"AgentName"},
			wantInstead: []string{"In place of AgentName, write {{.Agent}} in the agent's nudge."},
		},
		{
			name: "a pool naming its instance and work dir", template: "{{ .TemplateName }} works in {{ .WorkDir }}.", workDir: ".gc/worktrees/{{ .AgentBase }}", spec: config.BuiltinProviderAlias("claude"),
			wantNamed:   []string{"TemplateName", "WorkDir"},
			wantInstead: []string{"In place of TemplateName, write {{.AgentBase}} in the agent's nudge.", "In place of WorkDir, write {{.WorkDir}} in the agent's nudge."},
		},
		{
			name: "a pool whose work query names its instance", template: "Find work with {{ .WorkQuery }}.", workQuery: "my-tracker list --assignee={{ .AgentBase }}", spec: config.BuiltinProviderAlias("claude"),
			wantNamed:   []string{"WorkQuery"},
			wantInstead: []string{"The nudge has no placeholder for WorkQuery, so have the nudge tell the agent to run `gc hook`, which runs its work_query."},
		},
		{name: "a pool whose sessions share a work dir", template: "Work in {{ .WorkDir }}.", spec: config.BuiltinProviderAlias("claude")},
		{name: "a pool rendering only shared values", template: "City {{ .CityRoot }}, rig {{ .RigName }}.", spec: config.BuiltinProviderAlias("claude")},
		{name: "a singleton naming its agent", template: "You are {{ .AgentName }}.", maxActive: intPtr(1), spec: config.BuiltinProviderAlias("claude")},
		{
			name: "a singleton that two named sessions back, naming its agent", template: "You are {{ .AgentName }}.", maxActive: intPtr(1),
			named: []config.NamedSession{{Name: "alice", Template: "worker"}, {Name: "bob", Template: "worker"}}, spec: config.BuiltinProviderAlias("claude"),
			wantNamed:   []string{"AgentName"},
			wantInstead: []string{"In place of AgentName, write {{.Agent}} in the agent's nudge."},
		},
		{
			name: "a singleton that two named sessions back, rendering only shared values", template: "City {{ .CityRoot }}, template {{ .TemplateName }}.", maxActive: intPtr(1),
			named: []config.NamedSession{{Name: "alice", Template: "worker"}, {Name: "bob", Template: "worker"}}, spec: config.BuiltinProviderAlias("claude"),
		},
		{name: "a pool whose prompt stays in the first turn", template: "You are {{ .AgentName }}.", spec: switchedOff},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cityPath := t.TempDir()
			tmpl := writePromptFile(t, cityPath, "prompts/worker.template.md", tc.template)
			cfg := &config.City{
				Workspace:     config.Workspace{Name: "demo"},
				Agents:        []config.Agent{{Name: "worker", Provider: "claude", Session: "tmux", PromptTemplate: tmpl, WorkDir: tc.workDir, WorkQuery: tc.workQuery, MaxActiveSessions: tc.maxActive}},
				NamedSessions: tc.named,
				Providers:     map[string]config.ProviderSpec{"claude": tc.spec},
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
			detail := res.Details[0]
			want := "worker: system prompt differs between its sessions, because the prompt template renders " + strings.Join(tc.wantNamed, ", ") + "."
			if !strings.HasPrefix(detail, want) {
				t.Fatalf("detail %q, want it to begin %q", detail, want)
			}
			for _, instead := range append(tc.wantInstead, "(docs/guides/what-an-agent-reads.md).") {
				if !strings.Contains(detail, instead) {
					t.Fatalf("detail %q, want it to contain %q", detail, instead)
				}
			}

			var stderr bytes.Buffer
			resolved, err := config.ResolveProvider(&cfg.Agents[0], &cfg.Workspace, cfg.Providers, lookPath)
			if err != nil {
				t.Fatalf("ResolveProvider: %v", err)
			}
			reportPromptSessionValues(cityPath, "demo", cfg, &cfg.Agents[0], resolved, &stderr)
			if got := stderr.String(); got != "gc prime: warning: "+detail+"\n" {
				t.Fatalf("gc prime --strict report = %q, want the check's detail %q", got, detail)
			}
		})
	}
}

// TestPromptSessionValuesOfferPlaceholdersThatRenderTheValue pins that each
// nudge placeholder the check tells an author to write in place of a value
// renders, through the nudge's strict render, the value the prompt template
// rendered for the same session, so an author who moves the value as the check
// says keeps the session's detail and the agent still starts.
func TestPromptSessionValuesOfferPlaceholdersThatRenderTheValue(t *testing.T) {
	cityPath := t.TempDir()
	cfg := &config.City{
		Workspace: config.Workspace{Name: "demo"},
		Rigs:      []config.Rig{{Name: "my-rig", Path: cityPath + "/my-rig"}},
		Agents:    []config.Agent{{Name: "worker", Dir: "my-rig", WorkDir: ".gc/worktrees/{{ .AgentBase }}", MaxActiveSessions: intPtr(3)}},
	}
	a := &cfg.Agents[0]
	instance, qualifiedName, _ := poolDesiredRequestIdentity(a, 2)
	prompt := sessionPromptContext(cityPath, "demo", cfg, a, promptSession{instance: instance, qualifiedName: qualifiedName}, config.QueryTopology{})
	// The context resolveTemplate renders the nudge with for the same launch.
	nudge := sessionSetupContextForAgent(cityPath, "demo", qualifiedName, instance, cfg.Rigs)
	workDir, err := resolveConfiguredWorkDirPathUnvalidated(cityPath, "demo", qualifiedName, instance, cfg.Rigs)
	if err != nil {
		t.Fatalf("resolving the launch's work dir: %v", err)
	}
	nudge.Session, nudge.SessionID, nudge.WorkDir = "worker-2-session", "gc-2", workDir

	offer := regexp.MustCompile(`write (\{\{[^}]*\}\}) in the agent's nudge`)
	offered := 0
	for _, f := range promptSessionFields {
		for _, m := range offer.FindAllStringSubmatch(f.instead, -1) {
			placeholder := m[1]
			offered++
			got, err := renderAgentNudge(placeholder, nudge)
			if err != nil {
				t.Errorf("%s: the offered %s does not render in the nudge: %v", f.name, placeholder, err)
				continue
			}
			if want := *f.at(&prompt); got != want || want == "" {
				t.Errorf("%s: the offered %s renders %q in the nudge, want the prompt's %q", f.name, placeholder, got, want)
			}
		}
	}
	if offered == 0 {
		t.Fatal("no value offers a nudge placeholder")
	}
}
