package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"strings"
	"time"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
)

// startupPromptCity delivers startup prompts to launches of one city's sessions
// that gc starts outside the reconciler: the CLI and API worker-factory resume
// resolvers (ga-4k4zfk). The reconciler renders and delivers its own prompt.
// now is the clock a launch's beacon reads, time.Now when nil.
type startupPromptCity struct {
	path   string
	cfg    *config.City
	stderr io.Writer
	now    func() time.Time
}

// applyTo returns hints with the startup prompt of the session described by
// info delivered for a launch that resumes it. resolved and transport are the
// provider and transport the caller resolved for this launch. On a provider
// and runtime that pass the prompt into the agent's system prompt, every such
// launch does. The hints are a caller's (an attach, a submit, an interrupting
// submit), so they carry no opening text (startupPromptSource.CallerWake): a
// conversation that began with the prompt there is resumed with nothing
// typed, and one that did not gets the prompt itself as the post-start nudge.
// Elsewhere the prompt rides the post-start nudge. A launch that owes the
// opening text, a new conversation's included, is planned again when it
// launches (launchHints). Either way
// the launch env carries GC_STARTUP_PROMPT_DELIVERED,
// so the SessionStart hook adds context without repeating a prompt it cannot
// inline past the provider's size cap. It applies the reconciler's promptDelivery
// policy and returns hints unchanged when nothing can or needs to be delivered:
// a closed session, a session with no agent config or prompt, a client's provider
// chat (isClientProviderChat), and a runtime that
// cannot be confirmed to carry a nudge (subprocess ignores cfg.Nudge, so marking
// the launch delivered would suppress the hook and lose the prompt).
//
// Running sessions are NOT skipped. The worker factory resolves these hints once
// per handle, and an interrupting submit stops a running session and relaunches
// it with the same hints (Manager.interruptAndSubmitLocked), so the payload must
// already be there when a handle is built over a live runtime.
func (c startupPromptCity) applyTo(info session.Info, resolved *config.ResolvedProvider, transport string, hints runtime.Config) (runtime.Config, error) {
	agent, runtimeName := c.startupAgent(info, transport)
	if agent == nil {
		return hints, nil
	}
	rendered := c.promptFor(agent, info)
	if rendered == "" {
		return hints, nil
	}
	src := c.source(agent, runtimeName, info, resolved, transport, rendered, hints.Nudge)
	src.CallerWake = true
	plan, err := planStartupPrompt(src, startupPromptResumeLaunch)
	if err != nil {
		return runtime.Config{}, err
	}
	// hints.Env can alias the caller's session env; the marker belongs to this
	// launch only.
	hints.Env = maps.Clone(hints.Env)
	plan.applyTo(&hints)
	return hints, nil
}

// source is the startupPromptSource of a launch of the session described by
// info for agent a on runtimeName, over the provider and transport the launch
// resolved, with rendered as the agent's rendered prompt (promptFor) and nudge
// as its opening text's nudge. Its Prompt and Beacon are composed as the
// controller composes a start's (resolveTemplate), so a launch here sends the
// text a controller start of the same session sends.
func (c startupPromptCity) source(a *config.Agent, runtimeName string, info session.Info, resolved *config.ResolvedProvider, transport, rendered, nudge string) startupPromptSource {
	cityName := loadedCityName(c.cfg, c.path)
	name := primeAgentName(a, info)
	at := time.Now()
	if c.now != nil {
		at = c.now()
	}
	hasHooks := resolved != nil && config.AgentHasHooks(a, &c.cfg.Workspace, resolved.Name, c.cfg.Providers)
	return startupPromptSource{
		TemplateName:                a.QualifiedName(),
		SessionName:                 info.SessionName,
		InstanceName:                info.AgentName,
		Prompt:                      composeStartupPrompt(runtime.FormatBeaconAt(cityName, name, !hasHooks && rendered == "", at), rendered, false),
		Beacon:                      runtime.FormatBeaconAt(cityName, name, false, at),
		IsACP:                       transport == config.SessionTransportACP,
		ResolvedProvider:            resolved,
		HintNudge:                   nudge,
		RuntimeName:                 runtimeName,
		CityRuntimes:                c.cfg.Runtimes,
		Fork:                        strings.TrimSpace(info.BrainParentSID) != "",
		ConversationHasSystemPrompt: info.SystemPromptCarriesPrompt(),
	}
}

// startupAgent is the agent whose startup text a launch of the session
// described by info over transport delivers, and the runtime the launch runs
// on, or a nil agent when the launch delivers none: a closed session, a
// session with no agent config, a client's provider chat
// (isClientProviderChat), and a runtime that cannot be confirmed to carry a
// nudge (subprocess ignores cfg.Nudge, so marking the launch delivered would
// suppress the hook and lose the prompt).
func (c startupPromptCity) startupAgent(info session.Info, transport string) (*config.Agent, string) {
	if info.Closed {
		return nil, ""
	}
	agent := findAgentByTemplate(c.cfg, info.Template)
	if agent == nil {
		return nil, ""
	}
	// A client's provider chat gets no worker persona on any start path: the
	// hook (primeHookClientChat) and the reconciler send it the beacon alone.
	if isClientProviderChat(agent, info.SessionOrigin, info.Alias) {
		return nil, ""
	}
	runtimeName := effectiveSessionProvider(agent.Session, c.cfg.Session.Provider)
	if transport != config.SessionTransportACP && promptDeliverySupportFor(runtimeName, c.cfg.Runtimes) == promptDeliverySupportUnsupported {
		return nil, ""
	}
	return agent, runtimeName
}

// launchHints is the session Manager's launch hook for the city's CLI and
// API starts (session.WithLaunchHints). A handle's hints are a caller's
// (applyTo), so they carry no opening text. At the launch the hook plans the
// start as the controller plans its own (planStartupPrompt), over the
// provider and transport the session's worker handle resolves
// (resolveWorkerLaunchProvider). A launch that begins a conversation
// (runtime.Config.BeginsConversation) takes the controller's fresh plan. A
// resume takes the controller's resume plan, with the opening text, when work
// waits for the session, read live through probe (workWaitsFor: a read that
// fails counts as work), and otherwise launches with the caller's hints. A
// message the caller sent waits behind the launch's first turn in the
// session's queue. A nudge that fails to render refuses the start, naming the
// agent and the field.
func (c startupPromptCity) launchHints(probe openWorkProbe) session.LaunchHints {
	return func(_ context.Context, info session.Info, pr session.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
		resolved, transport, err := resolveWorkerLaunchProvider(c.path, c.cfg, info, strings.TrimSpace(pr.Metadata["real_world_app_session_kind"]), pr.Metadata)
		if err != nil {
			return runtime.Config{}, err
		}
		if resolved == nil {
			return hints, nil
		}
		agent, runtimeName := c.startupAgent(info, transport)
		if agent == nil || suppressStartupPromptForAgent(agent) {
			return hints, nil
		}
		if !hints.BeginsConversation && !workWaitsFor(probe, info) {
			return hints, nil
		}
		nudge, err := renderAgentNudge(agent.Nudge, c.nudgeContext(agent, info, hints.WorkDir))
		if err != nil {
			return runtime.Config{}, fmt.Errorf("agent %q: expand nudge %q: %w", agent.QualifiedName(), agent.Nudge, err)
		}
		launch := startupPromptResumeLaunch
		if hints.BeginsConversation {
			launch = startupPromptFreshLaunch
		}
		plan, err := planStartupPrompt(c.source(agent, runtimeName, info, resolved, transport, c.promptFor(agent, info), nudge), launch)
		if err != nil {
			return runtime.Config{}, err
		}
		// hints.Env can alias the caller's session env; the marker belongs to
		// this launch only.
		hints.Env = maps.Clone(hints.Env)
		plan.applyTo(&hints)
		return hints, nil
	}
}

// cliLaunchHints is the launch hook of the session Manager starts a CLI
// command makes (launchHints). Its work read is the controller's own
// (liveOpenWorkProbe) over the work legs cliLaunchWorkLegs opens at the read.
// Legs that do not all open are an error, which counts as work.
func cliLaunchHints(cityPath string, cfg *config.City) session.LaunchHints {
	if cfg == nil {
		return nil
	}
	probe := func(info session.Info) (bool, error) {
		legs, err := cliLaunchWorkLegs(cityPath, cfg)
		if err != nil {
			return false, err
		}
		return liveOpenWorkProbe(newSeatWork(legs))(info)
	}
	return startupPromptCity{path: cityPath, cfg: cfg, stderr: os.Stderr}.launchHints(probe)
}

// cliLaunchWorkLegs opens the work legs a CLI launch reads a session's work
// over. Every CLI worker factory carries the hook that calls it, and test
// bodies that the resource census holds to no resource use (TESTING.md,
// reviewed_hermetic_body) reach such factories through the commands they
// test. It is a variable so that building a factory refers to no store
// opener: the stores open only when a launch reads work. A test stands in
// the stores through it.
var cliLaunchWorkLegs = openCLILaunchWorkLegs

// openCLILaunchWorkLegs opens the city's work store and its rig stores, as a
// one-shot command does, and returns the work legs over them. A rig store
// that does not open is an error naming the rig, since legs without it would
// read a session's work there as none.
func openCLILaunchWorkLegs(cityPath string, cfg *config.City) (WorkLegs, error) {
	city, err := openCityStoreAtWithConfig(cityPath, cfg)
	if err != nil {
		return WorkLegs{}, fmt.Errorf("opening the city's store: %w", err)
	}
	rigs, failures := openStandaloneRigStores(cityRigs(cfg), cityPath, oneShotRigStoreOpener(cfg), sequentialRigStoreOpens)
	if len(failures) > 0 {
		errs := make([]error, 0, len(failures))
		for _, f := range failures {
			errs = append(errs, fmt.Errorf("opening rig %q's store: %w", f.rig, f.err))
		}
		return WorkLegs{}, errors.Join(errs...)
	}
	return workLegsFromCensus(cityPath, cfg, cityWorkLegOf(cliStores(cityPath, city).Work()), rigs), nil
}

// nudgeContext is the context agent a's nudge renders with for a launch of
// the session described by info in workDir: the values resolveTemplate gives
// a controller start, read from the session's own record.
func (c startupPromptCity) nudgeContext(a *config.Agent, info session.Info, workDir string) SessionSetupContext {
	ctx := sessionSetupContextForAgent(c.path, loadedCityName(c.cfg, c.path), primeAgentName(a, info), a, c.cfg.Rigs)
	ctx.Session = info.SessionName
	ctx.SessionID = info.ID
	ctx.WorkDir = workDir
	ctx.ConfigDir = resolveConfigDir(c.path, a.SourceDir)
	return ctx
}

// primeAgentName is the agent name the prompt of the session described by
// info renders for: the session's own agent name, else a's qualified name.
func primeAgentName(a *config.Agent, info session.Info) string {
	return firstNonEmptyGCString(info.AgentName, a.QualifiedName())
}

// promptFor renders the prompt gc prime would emit for agent a in the session
// described by info, or "" when there is nothing to deliver. The template
// context is built from the session's own identity, never from the calling
// process's GC_* environment: a CLI or API resolver runs in an operator's shell
// or the controller, so ambient identity would render another agent's prompt.
// The result is gc prime's rendering, which the hook would otherwise carry: it
// has no beacon (the hook still emits one) and no assigned-skills appendix, and
// it uses the controller-safe query topology the reconciler renders with
// (cityQueryTopology reopens the storage binding, which a controller must not do).
func (c startupPromptCity) promptFor(a *config.Agent, info session.Info) string {
	promptTemplate := startupPromptTemplate(c.cfg, a)
	if promptTemplate == "" || suppressStartupPromptForAgent(a) {
		return ""
	}
	identity := primeSessionIdentity{
		Alias: info.Alias,
		Agent: primeAgentName(a, info),
		Dir:   info.WorkDir,
	}
	cityName := loadedCityName(c.cfg, c.path)
	ctx := buildPrimeContextWithIdentity(c.path, cityName, a, c.cfg.Rigs,
		config.QueryTopology{Beads: c.cfg.Beads}, identity, c.stderr)
	ctx.ProviderKey, ctx.ProviderDisplayName = providerInfoForAgent(a, &c.cfg.Workspace, c.cfg.Providers)
	ctx.InstructionsFile = instructionsFileForAgent(a, &c.cfg.Workspace, c.cfg.Providers)
	// Render a view of the agent that carries the template: an implicit
	// agent's own PromptTemplate is empty.
	withTemplate := *a
	withTemplate.PromptTemplate = promptTemplate
	return renderPrimeAgentPrompt(c.path, cityName, c.cfg, &withTemplate, ctx, c.stderr).Text
}
