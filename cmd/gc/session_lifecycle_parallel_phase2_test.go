package main

import (
	"encoding/json"
	"errors"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/clock"
	"github.com/gastownhall/gascity/internal/config"
	sessionpkg "github.com/gastownhall/gascity/internal/session"
	"github.com/gastownhall/gascity/internal/session/sessiontest"
	"github.com/gastownhall/gascity/internal/shellquote"
	workertest "github.com/gastownhall/gascity/internal/worker/workertest"
)

func TestPhase2InitialInputDelivery(t *testing.T) {
	reporter := newPhase2Reporter(t, "phase2-input-delivery")

	// The resume cases below model a legitimate resume (the keyed transcript is
	// present on disk). Stub the stale-resume probe to report "present" so the
	// pre-flight guard does not reclassify these resumes as fresh starts; the
	// guard's missing-transcript behavior is covered by TestStaleResumeKeyProbe
	// and the transcript layer's TestHasKeyedTranscript.
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	for _, tc := range selectedPhase2ProviderCases(t) {
		tc := tc
		t.Run(string(tc.profileID), func(t *testing.T) {
			t.Run(string(workertest.RequirementInputInitialMessageFirstStart), func(t *testing.T) {
				prepared := preparePhase2Start(t, tc, "", map[string]string{
					"initial_message": "Do the first task.",
				})

				reporter.Require(t, initialMessageFirstStartResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputInitialMessageResume), func(t *testing.T) {
				prepared := preparePhase2Start(t, tc, "already-started", map[string]string{
					"initial_message": "Do the first task.",
				})

				reporter.Require(t, initialMessageResumeResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputOverrideDefaults), func(t *testing.T) {
				prepared := preparePhase2Start(t, tc, "", map[string]string{
					"initial_message":        "Ship it.",
					phase2OverrideOption(tc): tc.overrideValue,
				})

				reporter.Require(t, inputOverrideDefaultsResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputInProgressResumeRestart), func(t *testing.T) {
				prepared := preparePhase2ResumeRestartStart(t, tc, map[string]string{
					"initial_message": "Do the first task.",
				}, true)

				reporter.Require(t, inProgressResumeRestartResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputPreClaimResumeRestart), func(t *testing.T) {
				prepared := preparePhase2ResumeRestartStart(t, tc, map[string]string{
					"initial_message": "Do the first task.",
				}, false)

				reporter.Require(t, preClaimResumeRestartResult(tc, prepared))
			})
		})
	}
}

// TestPhase2HookInstalledResumeInputDelivery re-runs the resume input
// requirements with the profile's provider hooks installed and adds
// WC-INPUT-006. Installing hooks is what flips a hook-primed family
// (opencode, mimocode) onto the configured-nudge-only resume path; every
// other family must keep the rendered prompt in its restart turn even with
// hooks installed, because their hooks prime once at SessionStart.
func TestPhase2HookInstalledResumeInputDelivery(t *testing.T) {
	reporter := newPhase2Reporter(t, "phase2-input-delivery-hook-installed")

	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	for _, tc := range selectedPhase2ProviderCases(t) {
		tc := tc
		t.Run(string(tc.profileID), func(t *testing.T) {
			t.Run(string(workertest.RequirementInputHookPrimedResumeRoleOmitted), func(t *testing.T) {
				prepared := preparePhase2StartWithHooks(t, tc, "already-started", map[string]string{
					"initial_message": "Do the first task.",
				}, true)

				reporter.Require(t, hookPrimedResumeRoleResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputInitialMessageResume), func(t *testing.T) {
				prepared := preparePhase2StartWithHooks(t, tc, "already-started", map[string]string{
					"initial_message": "Do the first task.",
				}, true)

				reporter.Require(t, initialMessageResumeResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputInProgressResumeRestart), func(t *testing.T) {
				prepared := preparePhase2ResumeRestartStartWithHooks(t, tc, map[string]string{
					"initial_message": "Do the first task.",
				}, true, true)

				reporter.Require(t, inProgressResumeRestartResult(tc, prepared))
			})

			t.Run(string(workertest.RequirementInputPreClaimResumeRestart), func(t *testing.T) {
				prepared := preparePhase2ResumeRestartStartWithHooks(t, tc, map[string]string{
					"initial_message": "Do the first task.",
				}, false, true)

				reporter.Require(t, preClaimResumeRestartResult(tc, prepared))
			})

			// A fresh start with hooks installed still delivers the rendered
			// prompt on the launch path for every family: the hook-primed
			// resume shortcut must never leak into a first incarnation
			// (gastownhall/gascity#5238).
			t.Run(string(workertest.RequirementInputInitialMessageFirstStart), func(t *testing.T) {
				prepared := preparePhase2StartWithHooks(t, tc, "", map[string]string{
					"initial_message": "Do the first task.",
				}, true)

				reporter.Require(t, initialMessageFirstStartResult(tc, prepared))
			})
		})
	}
}

// TestPhase2DefaultConfigurationHookPrimedResume pins that the hook-primed
// resume branch is reachable with the DEFAULT configuration: no
// install_agent_hooks, no hooks_installed. The runtime stages the launch
// family's overlay plugin for every opencode/mimocode session, so those
// profiles are hook-enabled out of the box and WC-INPUT-006 must hold for
// them without any hook declaration. (TestPhase2HookInstalledResumeInputDelivery
// covers the explicit-declaration shape for every profile.)
func TestPhase2DefaultConfigurationHookPrimedResume(t *testing.T) {
	reporter := newPhase2Reporter(t, "phase2-input-delivery-default-hook-primed")

	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	for _, tc := range selectedPhase2ProviderCases(t) {
		if !phase2HookSuppliesRolePerTurnFamilies[tc.family] {
			continue
		}
		tc := tc
		t.Run(string(tc.profileID), func(t *testing.T) {
			prepared := preparePhase2Start(t, tc, "already-started", map[string]string{
				"initial_message": "Do the first task.",
			})
			if len(prepared.candidate.tp.Hints.InstallAgentHooks) != 0 {
				t.Fatalf("fixture declares install_agent_hooks %v; this test models the default configuration", prepared.candidate.tp.Hints.InstallAgentHooks)
			}
			reporter.Require(t, hookPrimedResumeRoleResult(tc, prepared))
		})
	}
}

func TestPhase2HookEnabledClaudeFirstTurnStartupPayload(t *testing.T) {
	tc := phase2ProviderCaseForFamily(t, "claude")
	prepared := preparePhase2Start(t, tc, "", map[string]string{
		"initial_message": "Do the first task.",
	})

	if !prepared.candidate.tp.HookEnabled {
		t.Fatal("HookEnabled = false, want true for Claude phase2 profile")
	}
	if prepared.candidate.tp.ResolvedProvider == nil {
		t.Fatal("ResolvedProvider = nil, want Claude provider metadata")
	}
	if !prepared.candidate.tp.ResolvedProvider.SupportsHooks {
		t.Fatal("SupportsHooks = false, want true for Claude phase2 profile")
	}
	if prepared.cfg.PromptSuffix == "" {
		t.Fatal("PromptSuffix = empty, want first-turn startup payload to stay on launch for hook-enabled Claude")
	}
	// The rendered prompt rides the system prompt, and the first message is
	// the opener, which carries the worker nudge, so nothing is typed after.
	if got := prepared.cfg.SystemPrompt; got != "Base worker prompt" {
		t.Fatalf("SystemPrompt = %q, want the base startup prompt", got)
	}
	if got := prepared.cfg.SystemPromptFileFlag; got != "--append-system-prompt-file" {
		t.Fatalf("SystemPromptFileFlag = %q, want Claude's --append-system-prompt-file", got)
	}
	if got := prepared.cfg.Nudge; got != "" {
		t.Fatalf("Nudge = %q, want none after the opener", got)
	}

	payload, evidence, err := phase2PromptPayload(tc, prepared)
	if err != nil {
		t.Fatalf("phase2PromptPayload: %v (evidence=%v)", err, evidence)
	}
	if want := phase2Beacon(prepared) + "\n\nnudge-claude"; !strings.HasPrefix(payload, want+startupPromptNudgeSeparator) {
		t.Fatalf("payload = %q, want the opener %q first", payload, want)
	}
	if strings.Contains(payload, "Base worker prompt") {
		t.Fatalf("payload = %q, want the startup prompt out of the first message", payload)
	}
	if !strings.Contains(payload, "User message:\nDo the first task.") {
		t.Fatalf("payload = %q, want initial_message on first start", payload)
	}
	if strings.Count(payload, "Do the first task.") != 1 {
		t.Fatalf("payload = %q, want initial_message exactly once", payload)
	}

	// prompt_hash pins the rendered startup TEMPLATE prompt only. Even though the
	// delivered payload above carries the one-shot initial_message, the stored hash
	// must exclude it so a later Stage-4 re-derivation from the template still
	// matches (S19); hashing the delivered payload would re-prime the session
	// forever.
	if got, want := prepared.promptHash, sessionpkg.PromptHash("Base worker prompt"); got != want {
		t.Errorf("promptHash = %q, want base-template hash %q (initial_message must be excluded)", got, want)
	}
	if prepared.promptHash == sessionpkg.PromptHash(payload) {
		t.Errorf("promptHash must not hash the delivered payload %q (which includes initial_message)", payload)
	}
}

func TestPhase2InputResultFailureClassification(t *testing.T) {
	tc := selectedPhase2ProviderCases(t)[0]

	t.Run("prompt suffix parse failure stays requirement-scoped", func(t *testing.T) {
		prepared := preparePhase2Start(t, tc, "", map[string]string{
			"initial_message": "Do the first task.",
		})
		prepared.cfg.PromptSuffix = "'one' 'two'"

		result := initialMessageFirstStartResult(tc, prepared)
		if result.Status != workertest.ResultFail {
			t.Fatalf("result.Status = %q, want fail", result.Status)
		}
		if result.Requirement != workertest.RequirementInputInitialMessageFirstStart {
			t.Fatalf("result.Requirement = %q, want %q", result.Requirement, workertest.RequirementInputInitialMessageFirstStart)
		}
		if got := result.Evidence["prompt_suffix_parse_error"]; got == "" {
			t.Fatal("prompt_suffix_parse_error = empty, want parse failure evidence")
		}
	})

	t.Run("missing resolved provider fails without panic", func(t *testing.T) {
		prepared := preparePhase2Start(t, tc, "", map[string]string{
			"initial_message":        "Ship it.",
			phase2OverrideOption(tc): tc.overrideValue,
		})
		prepared.candidate.tp.ResolvedProvider = nil

		result := inputOverrideDefaultsResult(tc, prepared)
		if result.Status != workertest.ResultFail {
			t.Fatalf("result.Status = %q, want fail", result.Status)
		}
		if result.Requirement != workertest.RequirementInputOverrideDefaults {
			t.Fatalf("result.Requirement = %q, want %q", result.Requirement, workertest.RequirementInputOverrideDefaults)
		}
		if got := result.Evidence["resolved_provider"]; got != "" {
			t.Fatalf("resolved_provider = %q, want empty when provider is missing", got)
		}
	})
}

func preparePhase2Start(t *testing.T, tc phase2ProviderCase, startedConfigHash string, overrides map[string]string) *preparedStart {
	t.Helper()
	return preparePhase2StartWithHooks(t, tc, startedConfigHash, overrides, false)
}

func preparePhase2StartWithHooks(t *testing.T, tc phase2ProviderCase, startedConfigHash string, overrides map[string]string, installHooks bool) *preparedStart {
	t.Helper()

	rawOverrides, err := json.Marshal(overrides)
	if err != nil {
		t.Fatalf("json.Marshal(overrides): %v", err)
	}

	store := beads.NewMemStore()
	metadata := map[string]string{
		"session_name":        "phase2-" + tc.family,
		"template":            "worker",
		"template_overrides":  string(rawOverrides),
		"started_config_hash": startedConfigHash,
	}
	if startedConfigHash != "" {
		metadata["session_key"] = "phase2-resume-key"
	}
	session, err := store.Create(beads.Bead{
		Title:    "phase2-" + tc.family,
		Type:     sessionBeadType,
		Labels:   []string{sessionBeadLabel},
		Metadata: metadata,
	})
	if err != nil {
		t.Fatalf("Create session bead: %v", err)
	}

	prepared, err := prepareStartCandidate(startCandidate{
		info: sessiontest.SeedBead(t, session),
		tp:   phase2TemplateParamsWithHooks(t, tc, "Base worker prompt", installHooks),
	}, &config.City{}, store, &clock.Fake{Time: time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("prepareStartCandidate(%s): %v", tc.profileID, err)
	}
	return prepared
}

func preparePhase2ResumeRestartStart(t *testing.T, tc phase2ProviderCase, overrides map[string]string, assignedWork bool) *preparedStart {
	t.Helper()
	return preparePhase2ResumeRestartStartWithHooks(t, tc, overrides, assignedWork, false)
}

func preparePhase2ResumeRestartStartWithHooks(t *testing.T, tc phase2ProviderCase, overrides map[string]string, assignedWork, installHooks bool) *preparedStart {
	t.Helper()

	rawOverrides, err := json.Marshal(overrides)
	if err != nil {
		t.Fatalf("json.Marshal(overrides): %v", err)
	}

	store := beads.NewMemStore()
	session, err := store.Create(beads.Bead{
		Title:  "phase2-" + tc.family,
		Type:   sessionBeadType,
		Labels: []string{sessionBeadLabel},
		Metadata: map[string]string{
			"session_name":        "phase2-" + tc.family,
			"template":            "worker",
			"template_overrides":  string(rawOverrides),
			"started_config_hash": "already-started",
			"session_key":         "phase2-resume-key",
			// The conversation began with the prompt in its system prompt;
			// a profile without the flag ignores the record.
			sessionpkg.SystemPromptSessionKeyMetadataKey: "phase2-resume-key",
		},
	})
	if err != nil {
		t.Fatalf("Create session bead: %v", err)
	}

	if assignedWork {
		work, err := store.Create(beads.Bead{
			Title: "phase2 in-progress work",
			Type:  "task",
		})
		if err != nil {
			t.Fatalf("Create work bead: %v", err)
		}
		status := "in_progress"
		assignee := session.ID
		if err := store.Update(work.ID, beads.UpdateOpts{Status: &status, Assignee: &assignee}); err != nil {
			t.Fatalf("assign work bead: %v", err)
		}
	}

	tp := phase2TemplateParamsWithHooks(t, tc, "Base worker prompt", installHooks)
	tp.Hints.Nudge = ""
	prepared, err := prepareStartCandidate(startCandidate{
		info: sessiontest.SeedBead(t, session),
		tp:   tp,
	}, &config.City{}, store, &clock.Fake{Time: time.Date(2026, 4, 5, 12, 0, 0, 0, time.UTC)})
	if err != nil {
		t.Fatalf("prepareStartCandidate(%s): %v", tc.profileID, err)
	}
	return prepared
}

// A Claude session's launches carry its rendered prompt in the system prompt,
// and the session row names the conversation that began that way. A fresh
// start's first message is the opener and its commit records the new
// conversation's key. A wake of that conversation types only the opener; a
// wake of a conversation that began before the record existed replays the
// prompt; both still pass the prompt as the system prompt file and write no
// record. A start that begins a conversation without the system prompt clears
// a record an earlier conversation left, and so does a wake that passes no
// system prompt file: a compaction in that life would leave the conversation's
// recorded system prompt without the prompt.
func TestReconcilerSystemPromptConversationRecordAndWakeOpener(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	now := time.Date(2026, 11, 22, 12, 0, 0, 0, time.UTC)
	noWork := func(sessionpkg.Info) (bool, error) { return false, nil }
	prepareWith := func(t *testing.T, family string, metadata map[string]string, edit func(*TemplateParams), callerWake bool, openWork ...openWorkProbe) *preparedStart {
		t.Helper()
		tc := phase2ProviderCaseForFamily(t, family)
		store := beads.NewMemStore()
		metadata["session_name"], metadata["template"] = "phase2-"+family, "worker"
		session, err := store.Create(beads.Bead{Title: "phase2-" + family, Type: sessionBeadType, Labels: []string{sessionBeadLabel}, Metadata: metadata})
		if err != nil {
			t.Fatalf("Create session bead: %v", err)
		}
		tp := phase2TemplateParamsWithHooks(t, tc, "Base worker prompt", false)
		if edit != nil {
			edit(&tp)
		}
		sources := dispatchOptionSources{}
		if len(openWork) > 0 {
			sources.openWork = openWork[0]
		}
		prepared, err := prepareStartCandidateForCity(startCandidate{
			info:       sessiontest.SeedBead(t, session),
			tp:         tp,
			callerWake: callerWake,
		}, "", "", &config.City{}, nil, store, &clock.Fake{Time: now}, io.Discard, nil, sources)
		if err != nil {
			t.Fatalf("prepareStartCandidate(%s): %v", family, err)
		}
		return prepared
	}
	prepare := func(t *testing.T, family string, metadata map[string]string) *preparedStart {
		t.Helper()
		return prepareWith(t, family, metadata, nil, false)
	}
	recorded := func(prepared *preparedStart) (string, bool) {
		v, ok := startCommitPatch(prepared, prepared.candidate.info, now)[sessionpkg.SystemPromptSessionKeyMetadataKey]
		return v, ok
	}

	t.Run("fresh start records its conversation", func(t *testing.T) {
		prepared := prepare(t, "claude", map[string]string{})
		key := prepared.candidate.info.SessionKey
		if key == "" {
			t.Fatal("fresh Claude start minted no session key")
		}
		if prepared.cfg.SystemPrompt != "Base worker prompt" || prepared.cfg.SystemPromptFileFlag != "--append-system-prompt-file" {
			t.Fatalf("system prompt = %q via %q, want the prompt via Claude's flag", prepared.cfg.SystemPrompt, prepared.cfg.SystemPromptFileFlag)
		}
		if want := shellquote.Quote(phase2Beacon(prepared) + "\n\nnudge-claude"); prepared.cfg.PromptSuffix != want || prepared.cfg.Nudge != "" {
			t.Fatalf("first message = %q, nudge = %q; want the opener %q and nothing typed after", prepared.cfg.PromptSuffix, prepared.cfg.Nudge, want)
		}
		if got, ok := recorded(prepared); !ok || got != key {
			t.Fatalf("commit records %q (written %v), want the new conversation's key %q", got, ok, key)
		}
	})

	t.Run("wake of the recorded conversation types only the opener", func(t *testing.T) {
		prepared := prepare(t, "claude", map[string]string{
			"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
		})
		if want := phase2Beacon(prepared) + "\n\nnudge-claude"; prepared.cfg.Nudge != want {
			t.Fatalf("wake nudge = %q, want only the opener %q", prepared.cfg.Nudge, want)
		}
		if prepared.cfg.PromptSuffix != "" || prepared.cfg.SystemPrompt != "Base worker prompt" {
			t.Fatalf("wake launch = suffix %q, system prompt %q; want no argv prompt and the system prompt file", prepared.cfg.PromptSuffix, prepared.cfg.SystemPrompt)
		}
		if got, ok := recorded(prepared); ok {
			t.Fatalf("wake commit writes the record %q, want it left alone", got)
		}
	})

	t.Run("a caller's wake of the recorded conversation types nothing", func(t *testing.T) {
		prepared := prepareWith(t, "claude", map[string]string{
			"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
		}, nil, true, noWork)
		if prepared.cfg.Nudge != "" || prepared.cfg.PromptSuffix != "" {
			t.Fatalf("caller's wake = suffix %q, nudge %q; want nothing typed", prepared.cfg.PromptSuffix, prepared.cfg.Nudge)
		}
		if prepared.cfg.SystemPrompt != "Base worker prompt" || prepared.cfg.Env[startupPromptDeliveredEnv] != "1" {
			t.Fatalf("caller's wake = system prompt %q, marker %q; want the file to ride, marked delivered", prepared.cfg.SystemPrompt, prepared.cfg.Env[startupPromptDeliveredEnv])
		}
		if got, ok := recorded(prepared); ok {
			t.Fatalf("caller's wake commit writes the record %q, want it left alone", got)
		}
	})

	for _, tc := range []struct {
		name string
		work openWorkProbe
	}{
		{name: "work found waiting at the start", work: func(sessionpkg.Info) (bool, error) { return true, nil }},
		{name: "a work read that fails", work: func(sessionpkg.Info) (bool, error) { return false, errors.New("store unreachable") }},
		{name: "no work probe", work: nil},
	} {
		t.Run("a caller's wake types the opener on "+tc.name, func(t *testing.T) {
			var probes []openWorkProbe
			if tc.work != nil {
				probes = append(probes, tc.work)
			}
			prepared := prepareWith(t, "claude", map[string]string{
				"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
			}, nil, true, probes...)
			if want := phase2Beacon(prepared) + "\n\nnudge-claude"; prepared.cfg.Nudge != want {
				t.Fatalf("wake nudge = %q, want the opener %q", prepared.cfg.Nudge, want)
			}
		})
	}

	t.Run("a caller's wake of an older conversation replays the prompt alone", func(t *testing.T) {
		prepared := prepareWith(t, "claude", map[string]string{
			"started_config_hash": "already-started", "session_key": "k2", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
		}, nil, true, noWork)
		if want := "Base worker prompt"; prepared.cfg.Nudge != want {
			t.Fatalf("caller's wake nudge = %q, want the replayed prompt alone %q", prepared.cfg.Nudge, want)
		}
	})

	t.Run("wake of an older conversation replays the prompt", func(t *testing.T) {
		prepared := prepare(t, "claude", map[string]string{
			"started_config_hash": "already-started", "session_key": "k2", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
		})
		if want := "Base worker prompt" + startupPromptNudgeSeparator + "nudge-claude"; prepared.cfg.Nudge != want {
			t.Fatalf("wake nudge = %q, want the replay %q", prepared.cfg.Nudge, want)
		}
		if prepared.cfg.SystemPrompt != "Base worker prompt" {
			t.Fatalf("SystemPrompt = %q, want the file to ride the wake", prepared.cfg.SystemPrompt)
		}
		if got, ok := recorded(prepared); ok {
			t.Fatalf("wake commit writes the record %q, want it left alone", got)
		}
	})

	t.Run("a wake that passes no system prompt file clears the record", func(t *testing.T) {
		prepared := prepareWith(t, "claude", map[string]string{
			"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
		}, func(tp *TemplateParams) {
			off := *tp.ResolvedProvider
			off.SystemPromptFileFlag = ""
			tp.ResolvedProvider = &off
		}, false)
		if prepared.cfg.SystemPrompt != "" {
			t.Fatalf("SystemPrompt = %q, want none with the flag switched off", prepared.cfg.SystemPrompt)
		}
		if want := "Base worker prompt" + startupPromptNudgeSeparator + "nudge-claude"; prepared.cfg.Nudge != want {
			t.Fatalf("wake nudge = %q, want the replay %q", prepared.cfg.Nudge, want)
		}
		if got, ok := recorded(prepared); !ok || got != "" {
			t.Fatalf("commit records %q (written %v), want the record cleared", got, ok)
		}
	})

	t.Run("a start without the system prompt clears a stale record", func(t *testing.T) {
		prepared := prepare(t, "codex", map[string]string{sessionpkg.SystemPromptSessionKeyMetadataKey: "k1"})
		if prepared.cfg.SystemPrompt != "" {
			t.Fatalf("SystemPrompt = %q, want none for codex", prepared.cfg.SystemPrompt)
		}
		if got, ok := recorded(prepared); !ok || got != "" {
			t.Fatalf("commit records %q (written %v), want the stale record cleared", got, ok)
		}
	})
}

// A caller's wake reads the session's assigned work live where v2's start
// prepares its launch (prepareRow, over liveOpenWorkProbe). Work routed after
// the pass read the seat still types the opener into a system-prompt
// conversation, and a session with no work assigned resumes with nothing
// typed.
func TestCallerWakeReadsAssignedWorkLiveAtTheStart(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	tc := phase2ProviderCaseForFamily(t, "claude")
	for _, routed := range []bool{false, true} {
		name := "no work routed"
		if routed {
			name = "work routed after the pass read the seat"
		}
		t.Run(name, func(t *testing.T) {
			store := beads.NewMemStore()
			session, err := store.Create(beads.Bead{Title: "phase2-claude", Type: sessionBeadType, Labels: []string{sessionBeadLabel}, Metadata: map[string]string{
				"session_name": "phase2-claude", "template": "worker",
				"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1",
			}})
			if err != nil {
				t.Fatalf("Create session bead: %v", err)
			}
			info := sessiontest.SeedBead(t, session)
			sw := testSeatWork("", nil, store, nil)
			if has, err := sessionHasOpenAssignedWorkForConfigInfo(sw, info); err != nil || has {
				t.Fatalf("the pass's read = %v (err %v), want no work yet", has, err)
			}
			if routed {
				if _, err := store.Create(beads.Bead{Title: "routed task", Type: "task", Assignee: session.ID}); err != nil {
					t.Fatalf("Create work bead: %v", err)
				}
				if has, err := sessionHasOpenAssignedWorkForConfigInfo(sw, info); err != nil || has {
					t.Fatalf("the pass's snapshot after the routing = %v (err %v), want it stale, so only a live read finds the work", has, err)
				}
			}
			tp := phase2TemplateParamsWithHooks(t, tc, "Worker role prompt", false)
			reads := effectReads{city: store, legs: sw.Legs()}
			w := &World{Env: &reconcileEnv{Cfg: &config.City{}}}
			launch, err := launchWorkDirChoiceOf(reads, w, info, tp)
			if err != nil {
				t.Fatalf("launchWorkDirChoiceOf: %v", err)
			}
			prepared, err := prepareRow(reads, w, info, tp, launch, sessTranscriptPresent, true)
			if err != nil {
				t.Fatalf("prepareRow: %v", err)
			}
			want := ""
			if routed {
				want = phase2Beacon(prepared) + "\n\nnudge-claude"
			}
			if prepared.cfg.Nudge != want || prepared.cfg.PromptSuffix != "" {
				t.Fatalf("caller's wake = suffix %q, nudge %q; want nudge %q", prepared.cfg.PromptSuffix, prepared.cfg.Nudge, want)
			}
		})
	}
}

// A Claude session's launch reads the runtime the session runs on as its
// session provider is built: GC_SESSION over city.toml's [session] provider,
// with the claude profile's tmux override reading as that runtime. On a runtime
// that passes no file to the agent's CLI, a fresh start puts the prompt in its
// first turn, a wake replays it, and both clear the session's record. tmux
// passes the file whichever of the two chose it.
func TestReconcilerSystemPromptFollowsTheSessionRuntime(t *testing.T) {
	prevProbe := staleResumeKeyProbe
	staleResumeKeyProbe = func([]string, string, string, string) (present, probeable bool) { return true, true }
	t.Cleanup(func() { staleResumeKeyProbe = prevProbe })

	const prompt = "Base worker prompt"
	now := time.Date(2026, 11, 25, 12, 0, 0, 0, time.UTC)
	wake := map[string]string{"started_config_hash": "already-started", "session_key": "k1", sessionpkg.SystemPromptSessionKeyMetadataKey: "k1"}
	for _, tc := range []struct {
		name, city, gcSession string
		wake, wantFile        bool
	}{
		{name: "fresh start on a runtime GC_SESSION names over none in city.toml", gcSession: "k8s"},
		{name: "wake on a runtime GC_SESSION names over none in city.toml", gcSession: "k8s", wake: true},
		{name: "fresh start on a runtime city.toml names", city: "k8s"},
		{name: "wake on a runtime city.toml names", city: "k8s", wake: true},
		{name: "fresh start on tmux GC_SESSION names over city.toml's runtime", city: "k8s", gcSession: "tmux", wantFile: true},
		{name: "wake on tmux GC_SESSION names over city.toml's runtime", city: "k8s", gcSession: "tmux", wake: true, wantFile: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("GC_SESSION", tc.gcSession)
			tp := resolvePhase2TemplateOnRuntime(t, phase2ProviderCaseForFamily(t, "claude"), tc.city)
			tp.Prompt = prompt
			// A fresh start's session carries the record of an earlier
			// conversation, which the start replaces or clears.
			metadata := map[string]string{"session_name": "phase2-claude", "template": "worker", sessionpkg.SystemPromptSessionKeyMetadataKey: "k0"}
			if tc.wake {
				for k, v := range wake {
					metadata[k] = v
				}
			}
			store := beads.NewMemStore()
			session, err := store.Create(beads.Bead{Title: "phase2-claude", Type: sessionBeadType, Labels: []string{sessionBeadLabel}, Metadata: metadata})
			if err != nil {
				t.Fatalf("Create session bead: %v", err)
			}
			prepared, err := prepareStartCandidate(startCandidate{info: sessiontest.SeedBead(t, session), tp: tp}, &config.City{}, store, &clock.Fake{Time: now})
			if err != nil {
				t.Fatalf("prepareStartCandidate: %v", err)
			}
			cfg := prepared.cfg
			record, written := startCommitPatch(prepared, prepared.candidate.info, now)[sessionpkg.SystemPromptSessionKeyMetadataKey]
			opener := phase2Beacon(prepared) + "\n\nnudge-claude"

			if !tc.wantFile {
				if cfg.SystemPrompt != "" || cfg.SystemPromptFileFlag != "" {
					t.Fatalf("system prompt = %q via %q, want none on runtime %q", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag, tp.EffectiveSessionProvider)
				}
				if tc.wake {
					if want := prompt + startupPromptNudgeSeparator + "nudge-claude"; cfg.Nudge != want || cfg.PromptSuffix != "" {
						t.Fatalf("wake = suffix %q, nudge %q; want the replay %q typed", cfg.PromptSuffix, cfg.Nudge, want)
					}
				} else {
					if cfg.PromptSuffix != shellquote.Quote(prompt) || cfg.Nudge != "nudge-claude" {
						t.Fatalf("fresh start = suffix %q, nudge %q; want the prompt as the first message and the nudge after it", cfg.PromptSuffix, cfg.Nudge)
					}
					if _, delivery, err := templateParamsToConfigWithDelivery(tp); err != nil || delivery.EffectiveMode != "argv" {
						t.Fatalf("delivery mode = %q (err %v), want argv", delivery.EffectiveMode, err)
					}
				}
				if !written || record != "" {
					t.Fatalf("commit records %q (written %v), want the record cleared", record, written)
				}
				return
			}

			if cfg.SystemPrompt != prompt || cfg.SystemPromptFileFlag != "--append-system-prompt-file" {
				t.Fatalf("system prompt = %q via %q, want the prompt via Claude's flag on runtime %q", abbreviate(cfg.SystemPrompt), cfg.SystemPromptFileFlag, tp.EffectiveSessionProvider)
			}
			if tc.wake {
				if cfg.Nudge != opener || cfg.PromptSuffix != "" {
					t.Fatalf("wake = suffix %q, nudge %q; want only the opener %q typed", cfg.PromptSuffix, cfg.Nudge, opener)
				}
				if written {
					t.Fatalf("wake commit writes the record %q, want it left alone", record)
				}
				return
			}
			if cfg.PromptSuffix != shellquote.Quote(opener) || cfg.Nudge != "" {
				t.Fatalf("fresh start = suffix %q, nudge %q; want the opener %q and nothing typed after", cfg.PromptSuffix, cfg.Nudge, opener)
			}
			if key := prepared.candidate.info.SessionKey; key == "" || !written || record != key {
				t.Fatalf("commit records %q (written %v), want the new conversation's key %q", record, written, key)
			}
		})
	}
}
