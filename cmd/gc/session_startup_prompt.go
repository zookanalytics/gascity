package main

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
	"github.com/gastownhall/gascity/internal/session"
)

// startupPromptCity plans the startup text of the launches the session
// Manager makes of one city's sessions outside the reconciler: the CLI's and
// the API's (launchHints). resolve resolves a session row as the controller
// resolves a row it starts (resolveLaunchTemplate), so a launch here sends the
// bytes a controller start of the same session sends. now is the clock a
// launch's beacon reads, time.Now when nil.
type startupPromptCity struct {
	path    string
	cfg     *config.City
	resolve func(info session.Info, now time.Time) templateResolution
	now     func() time.Time
}

// resolveLaunchTemplate resolves the session row info with its beacon at now
// through the controller's own per-row resolver (newTemplateResolver), under
// bp made read-only (agentBuildParams.readOnly): it stages nothing and writes
// no store. bp is the city's build params as the controller builds them
// (newAgentBuildParams), so the prompt, its assigned-skills appendix, the
// beacon and the nudge it renders are a controller start's.
func resolveLaunchTemplate(bp *agentBuildParams, info session.Info, now time.Time) templateResolution {
	bp.readOnly = true
	return newTemplateResolver(bp).ResolveAt(info, now)
}

// cliLaunchTemplate is the resolution a CLI launch makes of its session's row
// (resolveLaunchTemplate). Every CLI worker factory carries the hook that
// calls it, and test bodies that the resource census holds to no resource use
// (TESTING.md, reviewed_hermetic_body) reach such factories through the
// commands they test. It is a variable so that building a factory refers to
// no resolution: a resolution projects the session's backend env
// (sessionBackendEnvWithError), whose managed Dolt recovery path the census
// reads as a sleep and a subprocess, and it runs only at a launch. A test
// counts resolutions through it.
var cliLaunchTemplate = resolveLaunchTemplate

// startupAgent is the agent whose startup text a launch of the session
// described by info over transport delivers, or nil when the launch delivers
// none: a closed session, a session with no agent config, a client's provider
// chat (isClientProviderChat), and a runtime that cannot be confirmed to carry
// a nudge (subprocess ignores cfg.Nudge, so marking the launch delivered would
// suppress the hook and lose the prompt).
func (c startupPromptCity) startupAgent(info session.Info, transport string) *config.Agent {
	if info.Closed {
		return nil
	}
	agent := findAgentByTemplate(c.cfg, info.Template)
	if agent == nil {
		return nil
	}
	// A client's provider chat gets no worker persona on any start path: the
	// hook (primeHookClientChat) and the reconciler send it the beacon alone.
	if isClientProviderChat(agent, info.SessionOrigin, info.Alias) {
		return nil
	}
	runtimeName := effectiveSessionProvider(agent.Session, c.cfg.Session.Provider)
	if transport != config.SessionTransportACP && promptDeliverySupportFor(runtimeName, c.cfg.Runtimes) == promptDeliverySupportUnsupported {
		return nil
	}
	return agent
}

// launchHints is the session Manager's launch hook for the city's CLI and
// API starts (session.WithLaunchHints), and the only place those starts get
// their startup text: a worker handle's hints carry none. At the launch the
// hook resolves the session as the controller resolves a row it starts
// (resolve) and plans the launch as the controller plans its own
// (planStartupPrompt over launchStartupPromptSource), over the provider and
// transport the session's worker handle launches with
// (resolveWorkerLaunchProvider). A launch that begins a conversation
// (runtime.Config.BeginsConversation) takes the controller's fresh plan. A
// resume takes the controller's resume plan: with the opening text when work
// waits for the session, read live through probe (workWaitsFor: a read that
// fails counts as work), and otherwise as a caller's wake
// (startupPromptSource.CallerWake). A message the caller sent waits behind
// the launch's first turn in the session's queue. A template that does not
// resolve, or a nudge that fails to render, refuses the start.
func (c startupPromptCity) launchHints(probe openWorkProbe) session.LaunchHints {
	return func(_ context.Context, info session.Info, pr session.PersistedResponse, hints runtime.Config) (runtime.Config, error) {
		resolved, transport, _, err := resolveWorkerLaunchProvider(c.path, c.cfg, info, strings.TrimSpace(pr.Metadata["real_world_app_session_kind"]), pr.Metadata)
		if err != nil {
			return runtime.Config{}, err
		}
		if resolved == nil {
			return hints, nil
		}
		agent := c.startupAgent(info, transport)
		if agent == nil || suppressStartupPromptForAgent(agent) {
			return hints, nil
		}
		at := time.Now()
		if c.now != nil {
			at = c.now()
		}
		res := c.resolve(info, at)
		if res.Err != nil {
			return runtime.Config{}, fmt.Errorf("resolving the template of session %s: %w", info.ID, res.Err)
		}
		tp := res.TP
		nudge, err := tp.nudgeIn(hints.WorkDir)
		if err != nil {
			return runtime.Config{}, fmt.Errorf("agent %q: expand nudge %q: %w", tp.DisplayName(), tp.NudgeTemplate, err)
		}
		tp.Hints.Nudge = nudge
		src := launchStartupPromptSource(tp, info)
		// The handle launches the provider and transport it resolved, which a
		// session's own record can set apart from its template's, so the
		// channel follows the launch.
		src.ResolvedProvider = resolved
		src.IsACP = transport == config.SessionTransportACP
		src.HookEnabled = config.AgentHasHooks(agent, &c.cfg.Workspace, resolved.Name, c.cfg.Providers)
		launch := startupPromptFreshLaunch
		if !hints.BeginsConversation {
			launch = startupPromptResumeLaunch
			src.CallerWake = !workWaitsFor(probe, info)
		}
		plan, err := planStartupPrompt(src, launch)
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
// command makes (launchHints), resolving a session's template through
// resolve. Its work read is the controller's own (liveOpenWorkProbe) over the
// work legs cliLaunchWorkLegs opens at the read. Legs that do not all open
// are an error, which counts as work.
func cliLaunchHints(cityPath string, cfg *config.City, resolve func(session.Info, time.Time) templateResolution) session.LaunchHints {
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
	return startupPromptCity{path: cityPath, cfg: cfg, resolve: resolve}.launchHints(probe)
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
