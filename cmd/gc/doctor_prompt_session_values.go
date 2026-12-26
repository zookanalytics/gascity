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
			"take each named value out of the prompt template as its detail says (gc doctor --verbose prints the details)",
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
// renders values (promptSessionValues): it names each value and what takes
// its place outside the prompt template.
func promptSessionValuesDetail(agent string, values []promptSessionField) string {
	names := make([]string, len(values))
	for i, v := range values {
		names[i] = v.name
	}
	var b strings.Builder
	fmt.Fprintf(&b, "%s: system prompt differs between its sessions, because the prompt template renders %s.", agent, strings.Join(names, ", "))
	for _, v := range values {
		b.WriteString(" " + v.instead)
	}
	b.WriteString(" The nudge renders with each session's values in its first message (docs/guides/what-an-agent-reads.md).")
	return b.String()
}

// promptSessionValues names the values of one session that a's rendered
// prompt holds, for an agent whose prompt rides the system prompt
// (systemPromptFileFlagFor) and that has more than one session identity
// (promptSessions). It renders the prompt for two of the agent's sessions,
// with the context their launches build, and names each value whose change
// alone changes the bytes, or every value that differs when none does alone.
// It returns nil when the two renders match.
func promptSessionValues(cityPath, cityName string, cfg *config.City, a *config.Agent, resolved *config.ResolvedProvider, topo config.QueryTopology) []promptSessionField {
	if a == nil || a.PromptTemplate == "" || suppressStartupPromptForAgent(a) {
		return nil
	}
	sessions := promptSessions(cfg, cityName, a)
	if len(sessions) < 2 {
		return nil
	}
	isACP := config.ResolveSessionCreateTransport(a.Session, resolved) == config.SessionTransportACP
	if systemPromptFileFlagFor(resolved, isACP, effectiveSessionProvider(a.Session, cfg.Session.Provider)) == "" {
		return nil
	}
	first := sessionPromptContext(cityPath, cityName, cfg, a, sessions[0], topo)
	second := sessionPromptContext(cityPath, cityName, cfg, a, sessions[1], topo)
	fragments := effectivePromptFragments(cfg.Workspace.GlobalFragments, a.InjectFragments, a.AppendFragments, a.InheritedAppendFragments, cfg.AgentDefaults.AppendFragments)
	packDirs := cfg.PackDirsForRig(first.RigName)
	render := func(ctx PromptContext) string {
		return renderPrompt(fsys.OSFS{}, cityPath, cityName, a.PromptTemplate, ctx, cfg.Workspace.SessionTemplate, io.Discard, packDirs, fragments, nil)
	}
	base := render(first)
	if base == render(second) {
		return nil
	}
	var alone, differing []promptSessionField
	for _, f := range promptSessionFields {
		if *f.at(&first) == *f.at(&second) {
			continue
		}
		differing = append(differing, f)
		probe := first
		*f.at(&probe) = *f.at(&second)
		if render(probe) != base {
			alone = append(alone, f)
		}
	}
	if len(alone) > 0 {
		return alone
	}
	return differing
}

// promptSessionField is a PromptContext value a launch fills from the session
// it starts, named as a template writes it, with what takes its place outside
// the prompt template: the nudge's placeholder for the same value
// (SessionSetupContext), or, where the nudge has none, how the agent reads it.
type promptSessionField struct {
	name    string
	at      func(*PromptContext) *string
	instead string
}

// promptSessionFields are the values promptSessionValues compares.
var promptSessionFields = []promptSessionField{
	{
		"AgentName", func(c *PromptContext) *string { return &c.AgentName },
		"In place of AgentName, write {{.Agent}} in the agent's nudge.",
	},
	// A pool instance renders with its instance's agent, whose Name is the
	// instance name (poolDesiredRequestIdentity).
	{
		"TemplateName", func(c *PromptContext) *string { return &c.TemplateName },
		"In place of TemplateName, write {{.AgentBase}} in the agent's nudge. It names the pool instance, with its binding in front for an agent from an imported pack.",
	},
	{
		"WorkDir", func(c *PromptContext) *string { return &c.WorkDir },
		"In place of WorkDir, write {{.WorkDir}} in the agent's nudge.",
	},
	{
		"Branch", func(c *PromptContext) *string { return &c.Branch },
		"The nudge has no placeholder for Branch, so have the nudge tell the agent to read it with `git branch --show-current`.",
	},
	// A rig's recorded default_branch wins over the work dir's probe
	// (defaultBranchForRig), so sessions differ here only on a rig that
	// records none, where the nudge's {{.DefaultBranch}} is empty.
	{
		"DefaultBranch", func(c *PromptContext) *string { return &c.DefaultBranch },
		"The nudge's {{.DefaultBranch}} is the rig's recorded default_branch, which this rig lacks, so set default_branch on the agent's rig, and every session renders the same DefaultBranch.",
	},
	{
		"WorkQuery", func(c *PromptContext) *string { return &c.WorkQuery },
		"The nudge has no placeholder for WorkQuery, so have the nudge tell the agent to run `gc hook`, which runs its work_query.",
	},
	{
		"AssignedInProgressQuery", func(c *PromptContext) *string { return &c.AssignedInProgressQuery },
		"The nudge has no placeholder for AssignedInProgressQuery, so have the nudge tell the agent to run `gc hook`, which runs its work_query.",
	},
	{
		"AssignedReadyQuery", func(c *PromptContext) *string { return &c.AssignedReadyQuery },
		"The nudge has no placeholder for AssignedReadyQuery, so have the nudge tell the agent to run `gc hook`, which runs its work_query.",
	},
	{
		"RoutedPoolQuery", func(c *PromptContext) *string { return &c.RoutedPoolQuery },
		"The nudge has no placeholder for RoutedPoolQuery, so have the nudge tell the agent to run `gc hook`, which runs its work_query.",
	},
	{
		"SlingQuery", func(c *PromptContext) *string { return &c.SlingQuery },
		"The nudge has no placeholder for SlingQuery, so have the nudge tell the agent to run `gc sling`, which runs the target's sling_query.",
	},
}

// promptSession is one of an agent's sessions as its launch resolves it: the
// agent it renders with and its qualified name.
type promptSession struct {
	instance      *config.Agent
	qualifiedName string
}

// promptSessions returns two of a's sessions as their launches resolve them,
// or fewer when a has one session identity. An agent that runs more than one
// session (config.Agent.SupportsMultipleSessions) gives two pool slots
// (poolDesiredRequestIdentity). Any other agent gives the first two configured
// named sessions it backs, because each of them launches under its own
// identity (resolveConfiguredNamedSessionTemplate) whatever the agent's
// max_active_sessions.
func promptSessions(cfg *config.City, cityName string, a *config.Agent) []promptSession {
	if a.SupportsMultipleSessions() {
		sessions := make([]promptSession, 0, 2)
		for slot := 1; slot <= 2; slot++ {
			instance, qualifiedName, _ := poolDesiredRequestIdentity(a, slot)
			sessions = append(sessions, promptSession{instance: instance, qualifiedName: qualifiedName})
		}
		return sessions
	}
	var sessions []promptSession
	for i := range cfg.NamedSessions {
		spec, ok := findNamedSessionSpec(cfg, cityName, cfg.NamedSessions[i].QualifiedName())
		if !ok || namedSessionBackingTemplate(spec) != a.QualifiedName() {
			continue
		}
		sessions = append(sessions, promptSession{instance: a, qualifiedName: spec.Identity})
		if len(sessions) == 2 {
			break
		}
	}
	return sessions
}

// sessionPromptContext is the prompt context the launch of a's session s
// renders with: s's instance of the agent, its qualified name and its work
// dir, which the unvalidated resolver computes without creating it.
func sessionPromptContext(cityPath, cityName string, cfg *config.City, a *config.Agent, s promptSession, topo config.QueryTopology) PromptContext {
	instance, qualifiedName := s.instance, s.qualifiedName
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
