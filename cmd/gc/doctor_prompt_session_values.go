package main

import (
	"fmt"
	"io"
	"os"
	"sort"
	"strings"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/doctor"
	"github.com/gastownhall/gascity/internal/fsys"
)

// promptSessionValuesDoctorCheck reports each agent whose rendered prompt
// rides the system prompt and differs between two of its sessions
// (promptSessionValues). Every session of such an agent writes its prompt to
// the provider's prompt cache afresh, where a prompt that is the same for each
// of them is read from the cache. It warns and never refuses: a template may
// render a session's values at that cost.
type promptSessionValuesDoctorCheck struct {
	cityPath string
	cfg      *config.City
	lookPath config.LookPathFunc
}

func newPromptSessionValuesDoctorCheck(cityPath string, cfg *config.City, lookPath config.LookPathFunc) *promptSessionValuesDoctorCheck {
	return &promptSessionValuesDoctorCheck{cityPath: cityPath, cfg: cfg, lookPath: lookPath}
}

// Name implements doctor.Check.
func (*promptSessionValuesDoctorCheck) Name() string { return "prompt-session-values" }

// CanFix implements doctor.Check. The fix is a template edit, which belongs
// to the pack's author.
func (*promptSessionValuesDoctorCheck) CanFix() bool { return false }

// WarmupEligible implements doctor.Check. Rendering a prompt needs the whole
// city and rig configuration, which `gc start` warm-up runs without.
func (*promptSessionValuesDoctorCheck) WarmupEligible() bool { return false }

// Fix implements doctor.Check.
func (*promptSessionValuesDoctorCheck) Fix(_ *doctor.CheckContext) error { return nil }

// Run implements doctor.Check over every agent the budget check surveys
// (promptDeliveryBudgetDoctorCheck.Run).
func (c *promptSessionValuesDoctorCheck) Run(_ *doctor.CheckContext) *doctor.CheckResult {
	const name = "prompt-session-values"
	if c.cfg == nil {
		return okCheck(name, "no city config")
	}
	cityName := c.cfg.Workspace.Name
	topo := cityQueryTopology(c.cityPath, c.cfg)
	suspendState := loadSuspensionStateBestEffort(c.cityPath)

	agents := make([]config.Agent, len(c.cfg.Agents))
	copy(agents, c.cfg.Agents)
	sort.Slice(agents, func(i, j int) bool { return agents[i].QualifiedName() < agents[j].QualifiedName() })

	var details []string
	for i := range agents {
		a := agents[i]
		if a.PromptTemplate == "" || isAgentEffectivelySuspendedWith(c.cfg, c.cityPath, &a, suspendState) {
			continue
		}
		// A prompt_template that does not stat is config-refs' finding.
		if _, err := os.Stat(promptTemplateSourcePath(c.cityPath, a.PromptTemplate)); err != nil {
			continue
		}
		// A provider that fails to resolve is provider-catalog's finding, and
		// a nil one passes no system-prompt file, so the agent is skipped.
		resolved, _ := config.ResolveProvider(&a, &c.cfg.Workspace, c.cfg.Providers, c.lookPath)
		if values := promptSessionValues(c.cityPath, cityName, c.cfg, &a, resolved, topo); len(values) > 0 {
			details = append(details, promptSessionValuesDetail(a.QualifiedName(), values))
		}
	}
	if len(details) > 0 {
		return warnCheck(name,
			"one or more agents' system prompts differ between their sessions, so no session reads its prompt from the provider's prompt cache",
			"move each named value from the prompt template to the agent's nudge, which renders with the session's values in its first message",
			details)
	}
	return okCheck(name, "every agent's system prompt is the same for each of its sessions")
}

// reportPromptSessionValues writes gc prime --strict's warning for an agent
// whose system prompt differs between two of its sessions
// (promptSessionValues). It never fails the prime.
func reportPromptSessionValues(cityPath, cityName string, cfg *config.City, a *config.Agent, resolved *config.ResolvedProvider, stderr io.Writer) {
	values := promptSessionValues(cityPath, cityName, cfg, a, resolved, cityQueryTopology(cityPath, cfg))
	if len(values) == 0 {
		return
	}
	fmt.Fprintf(stderr, "gc prime: warning: %s\n", promptSessionValuesDetail(a.QualifiedName(), values)) //nolint:errcheck // diagnostics are best effort.
}

// promptSessionValuesDetail is the report line for agent's prompt, which
// renders values (promptSessionValues).
func promptSessionValuesDetail(agent string, values []string) string {
	return fmt.Sprintf("%s: system prompt differs between its sessions: the prompt template renders %s, which belongs in the agent's nudge, where it renders with each session's values in the first message", agent, strings.Join(values, ", "))
}

// promptSessionValues names the values of one session that a's rendered
// prompt holds, for an agent whose prompt rides the system prompt
// (systemPromptFileFlagFor) and that runs more than one session
// (config.Agent.SupportsMultipleSessions). It renders the prompt for two of
// the agent's sessions, with the context their launches build, and names each
// value whose change alone changes the bytes, or every value that differs when
// none does alone. It returns nil when the two renders match, which they
// always do for an agent with one session identity.
func promptSessionValues(cityPath, cityName string, cfg *config.City, a *config.Agent, resolved *config.ResolvedProvider, topo config.QueryTopology) []string {
	if a == nil || a.PromptTemplate == "" || suppressStartupPromptForAgent(a) || !a.SupportsMultipleSessions() {
		return nil
	}
	isACP := config.ResolveSessionCreateTransport(a.Session, resolved) == config.SessionTransportACP
	if systemPromptFileFlagFor(resolved, isACP, effectiveSessionProvider(a.Session, cfg.Session.Provider)) == "" {
		return nil
	}
	first := sessionPromptContext(cityPath, cityName, cfg, a, 1, topo)
	second := sessionPromptContext(cityPath, cityName, cfg, a, 2, topo)
	fragments := effectivePromptFragments(cfg.Workspace.GlobalFragments, a.InjectFragments, a.AppendFragments, a.InheritedAppendFragments, cfg.AgentDefaults.AppendFragments)
	packDirs := cfg.PackDirsForRig(first.RigName)
	render := func(ctx PromptContext) string {
		return renderPrompt(fsys.OSFS{}, cityPath, cityName, a.PromptTemplate, ctx, cfg.Workspace.SessionTemplate, io.Discard, packDirs, fragments, nil)
	}
	base := render(first)
	if base == render(second) {
		return nil
	}
	var alone, differing []string
	for _, f := range promptSessionFields {
		if *f.at(&first) == *f.at(&second) {
			continue
		}
		differing = append(differing, f.name)
		probe := first
		*f.at(&probe) = *f.at(&second)
		if render(probe) != base {
			alone = append(alone, f.name)
		}
	}
	if len(alone) > 0 {
		return alone
	}
	return differing
}

// promptSessionFields are the PromptContext values a launch fills from the
// session it starts, named as a template writes them.
var promptSessionFields = []struct {
	name string
	at   func(*PromptContext) *string
}{
	{"AgentName", func(c *PromptContext) *string { return &c.AgentName }},
	{"TemplateName", func(c *PromptContext) *string { return &c.TemplateName }},
	{"WorkDir", func(c *PromptContext) *string { return &c.WorkDir }},
	{"Branch", func(c *PromptContext) *string { return &c.Branch }},
	{"DefaultBranch", func(c *PromptContext) *string { return &c.DefaultBranch }},
	{"WorkQuery", func(c *PromptContext) *string { return &c.WorkQuery }},
	{"AssignedInProgressQuery", func(c *PromptContext) *string { return &c.AssignedInProgressQuery }},
	{"AssignedReadyQuery", func(c *PromptContext) *string { return &c.AssignedReadyQuery }},
	{"RoutedPoolQuery", func(c *PromptContext) *string { return &c.RoutedPoolQuery }},
	{"SlingQuery", func(c *PromptContext) *string { return &c.SlingQuery }},
}

// sessionPromptContext is the prompt context the launch of a's session in
// slot renders with: the slot's instance of the agent
// (poolDesiredRequestIdentity), its qualified name and its work dir, which
// the unvalidated resolver computes without creating it.
func sessionPromptContext(cityPath, cityName string, cfg *config.City, a *config.Agent, slot int, topo config.QueryTopology) PromptContext {
	instance, qualifiedName, _ := poolDesiredRequestIdentity(a, slot)
	ctx := buildAgentPromptContext(cityPath, cityName, instance, cfg.Rigs, topo, io.Discard)
	ctx.AgentName = qualifiedName
	if wd, err := resolveConfiguredWorkDirPathUnvalidated(cityPath, cityName, qualifiedName, instance, cfg.Rigs); err == nil {
		ctx.WorkDir = wd
		ctx.DefaultBranch = defaultBranchForRig(ctx.RigName, cfg.Rigs, ctx.WorkDir)
	}
	ctx.ProviderKey, ctx.ProviderDisplayName = providerInfoForAgent(a, &cfg.Workspace, cfg.Providers)
	ctx.InstructionsFile = instructionsFileForAgent(a, &cfg.Workspace, cfg.Providers)
	return ctx
}
