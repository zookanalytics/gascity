# Upstream sync 2026-12-30: carried-commit ledger

Rebase of the fork's carried commits from upstream base `afadc0cd4`
(2026-12-29, upstream #8542) onto `upstream/main` `a4006e1ab` (2026-12-30,
upstream #10465). 22 upstream commits came in (328 files, +22.7k/-1.3k
lines). The old fork tip was `bfa3e9c20`: 96 commits over the old base, of
which 92 were carried commits (the 92 of the last sync; no fork pull request
merged in between) and four were the storeclass baseline, the resource
census, the BUILD sync and the ledger.

The operator's instruction for this sync was the standing one, carry less,
with one build and deploy to follow it: the bd 1.4 to 1.5 store migration is
to be done once, on bd v1.5.1 final, which this upstream pins. Each carried
commit was evaluated against the new upstream by three independent audits,
plus an upstream briefing and an open-pull-request audit. No consolidation
map was made: the 92 commits are the consolidated set of one day earlier.
The operator then ruled on the one open question. The result on branch
`sync/upstream-2026-12-30` is 91 carried commits, three regenerated
artifacts (storeclass baseline, resource census, Bazel BUILD sync) and this
ledger: 95 over `upstream/main`. The carry against upstream is 39,356 added
lines over 632 files (ledgers excluded), against 39,321 over 634 before: it
did not shrink, because the one shed is 15 lines and the rework of
gc-emhlct on upstream's new resume code added more than that in tests.

Of the 92: none was dropped because upstream covers it, one was shed, none
was trimmed or folded. Of the 91 that remain, five changed in this sync and
86 replayed unchanged apart from context.

The largest fact of this sync is again outside the carry: upstream pins bd
and beads v1.5.1 final and documents the upgrade. Read "Operational notes
for the cutover build" before deploying; it replaces the rc.2 notes of the
2026-12-29 ledger.

Commits are cited by bead id and fork pull-request number, not by SHA: the
fork's SHAs are rewritten on every sync. Upstream commits are cited by SHA
and pull-request number. Verdict key as in the earlier ledgers: **KEEP**,
**DROP-ABSORBED**, **DROP-SUPERSEDED**, **DROP-OBSOLETE**, **REWORK**,
**REGENERATE**, **SQUASH**, and **SHED** (not covered upstream, dropped
because it is not load-bearing in this city, with the residual risk
recorded).

## What changed upstream (the parts that touched the carry)

- **Role prompt on resume** (`e8f0901f6` #6628): a resume no longer
  replays the role as a user turn where the provider hook supplies it to
  every generation (opencode and mimocode on the CLI transport;
  `startupPromptSource.roleSuppliedByHook`). Upstream added
  `TemplateParams.Beacon`, `startupPromptSource.Beacon`, `resumeNudge()`
  and `resumeStartupPromptPlan` under names the fork's gc-emhlct already
  used, removed nothing the fork needs, and excludes Claude by family, so
  the carry's feature (the role in Claude's system prompt on tmux) is not
  covered. Nine files of gc-emhlct conflicted.
- **Order open-work gate** (`42302d9a7` #6942): an unclaimed root-only
  order wisp stops holding the gate after max(2 x interval, 30 minutes);
  `hasOpenWork`, `hasOpenWorkStrict` and `orders.Store.HasOpenWork` take an
  `abandoned` predicate. It absorbs neither gc-7s8mo nor gc-xpnop0, which
  are about the tracking bead's lifetime. One fork test call needed the
  new argument.
- **`gc hook --claim` veto** (`828eafece` #10429): the
  `gc.work_outcome=blocked` veto runs where bd serves the work query, and
  `BdStore.Ready`'s tail was rewritten (`withholdByWorkOutcome`, a joined
  partial-result error). gc-due3fr's one projection line there was
  re-seated.
- **bd and beads v1.5.1** (`e489f9b25` #10433, `b463ed37e` #10462): rc.2 to
  rc.3 to v1.5.1 final in `go.mod`, `deps.env`, `MODULE.bazel` (the archive
  label is now `bd_bin_v1_5_1`) and five workflows. The accepted range of
  an installed bd (1.4.0 up to but not 1.6.0), the schema floor (v75) and
  the migration set are unchanged, and nothing between the two module
  trees touches `ListRequest`, `SkipCounts`, `ExcludeStatus`, children
  reads, repeated `--status`/`--id`, graph apply or batch create (module
  trees diffed in the cache). The fork carries no beads patch.
- **Split-city bd override** (`b2939fa6f` #10422): an operator override
  for a split city's bd, with a quarantine. It leaves the argv readers
  and the assertion gc-nflgxl edits alone; on this non-split city it adds
  four `gc storage vouch-bd` flags, one event type and one doctor warning.
- **Dialogs** (`1df9adfee` #10425, `cbae7e8b4` #10441, `ab8f5e737`
  #10444, `e8bf95e30` #3426): gc recognizes Claude Code's updated
  permission, question, workspace-trust and resume dialogs, and refuses to
  type a nudge into one. The four tmux carries (gc-beez, gc-2ipyrh,
  gc-bs82ij, gc-ph5ddl) merged without conflict.
- **Tick lock waits** (`ccd7993ae` #8506): tick-side session lock waits
  are bounded at 250 ms (`tickSessionLockContext`); gc-2ddu7 and
  gc-emhlct merge beside it.
- **Nothing else overlapped**: `2e721f619` #9764 (Windows symlink
  degrade), `60941bfc4` #10460 (Beads Cloud rigs), `72e0496a5` #10426,
  `64b8634e3` #10452, `f1f8a4b7b` #10458 and the docs and changelog
  commits share at most a file with a carry, never a hunk.
- **Ratchets**: storeclass files, the command census (`next_id` 219), the
  `ci.yml` hash, `max_modules` (737), `GC_NATIVE_DEP_MAX_BINARY_BYTES`
  (244,000,000), shard counts (`internal/beads` 14), the two-wave pin (98),
  requirement ids and `doctorCityStoreCheckCount` (28) are unchanged. The
  nightly hash moved (upstream's). The resource census grew from 788 to
  789 rows and the tmux test manifest by 13 lines. Go 1.27.5, Dolt 2.6.0
  and golangci-lint 2.14.0 are unchanged. No workflow gained or changed a
  `runs-on` line. Root `AGENTS.md` is 19,998 bytes upstream.

## Carried commits

In replay order. "unchanged" means the patch replayed with no change beyond
context.

| # | Bead / PR | Purpose | Status this sync |
|---|---|---|---|
| 1 | gc-119r | exclude slash-bearing strings from session bead ID heuristic | unchanged |
| 2 | gc-4kq5vc | pass SSH_AUTH_SOCK through to agent sessions | unchanged |
| 3 | gc-t4pi | skip embedded-Dolt tests on a bd built without CGO | unchanged |
| 4 | gc-beez (#104) | keep staged Codex hooks in the managed form | unchanged |
| 5 | gc-wq7t4 (#111) | synchronize activity-window tests on output, not the wall clock | unchanged |
| 6 | gc-zppbzq (#250) | expand city-level rig-scoped orders per rig | unchanged |
| 7 | gc-8o8un (#118) | stop the reload accept-refresh test deadlocking the binary | unchanged |
| 8 | gc-l2c6v (#122) | close the tickDebouncer cancelPending race with an in-flight fire | unchanged |
| 9 | gc-rfxju | reject nameless pool routes instead of stamping unclaimable steps | unchanged |
| 10 | gc-5fdrr (#144) | release a closed legacy holder's name to its configured identity | unchanged |
| 11 | gc-i52hj (#147) | defer the compact integrity gate on same-count hash drift | unchanged |
| 12 | gc-6a6vz (#155) | make a bounded order-history read store-complete | unchanged |
| 13 | gc-8jrtx (#156) | make load-sensitive push-gate test deadlines deterministic | unchanged |
| 14 | gc-gf1l6 (#162) | exclude merge-cadence beads from the detached-orphan sweep | unchanged |
| 15 | gc-4q9z5 (#168) | splice city.toml edits instead of re-encoding the file | unchanged |
| 16 | gc-ygqk7 (#171) | treat agent idle_timeout=0 as disabled in duration-range | unchanged |
| 17 | gc-9hy4l | gate worktree pruning on live-session liveness | unchanged |
| 18 | gc-f3k8d (#183) | let a queued session nudge carry a bead reference | unchanged |
| 19 | gc-d760o | keep pipefail from reading a grep -q match as absent in two scripts | unchanged |
| 20 | gc-c9upz (#164) | reinstall golangci-lint when the installed one is not the pin | unchanged |
| 21 | gc-cvl9w (#187) | add native ChildrenOfAny and batch convoy member resolution | unchanged |
| 22 | gc-ymv5j4 (#208) | list only open members in the open-work guard and sidecar close | unchanged |
| 23 | gc-7s8mo (#209) | keep an in-flight run's tracking bead until its timeout passes | one test call passes `nil` for the `abandoned` predicate upstream added to `hasOpenWorkStrict` (#6942) |
| 24 | gc-0mue2i (#210) | converge closed workflow roots that list no steps | unchanged |
| 25 | gc-2st54j (#204) | share each store's in-flight gate index read across the pass | unchanged |
| 26 | gc-stxs1f (#198) | isolate HOME in the legacy structured-transcript downgrade test | unchanged |
| 27 | gc-8g3jj (#192) | fail a backup sync that exits 0 without committing its manifest | unchanged |
| 28 | gc-92bf3j (#205) | pin GOTMPDIR to cmd/gc's per-run test temp root | unchanged |
| 29 | gc-dd0bdr (#221) | keep the caller's city path out of message assertions | unchanged |
| 30 | gc-dz7j6r (#203) | set the fixture's group in TestStatOwnerReportsRealOwnership | unchanged |
| 31 | gc-1ghh2b (#220) | keep fixture HOMEs off Homebrew's network on macOS | unchanged |
| 32 | gc-vf5swy (#201) | run test-local-parallel jobs in a non-login shell | unchanged |
| 33 | gc-k0n2xi (#223) | stop re-reading closed session history on every demand pass | unchanged |
| 34 | gc-ewcrp6 (#212) | run pre-commit's lint and codegen steps without bazel | unchanged |
| 35 | gc-d43dp4 (#231) | read bead graph children through ChildrenOfAny | unchanged |
| 36 | #237 | read darwin zombie state from kinfo_proc, not a forked ps | unchanged |
| 37 | gc-5pexef (#235) | keep the env slots of BEADS_ and BD_ keys a native Dolt open clears | unchanged |
| 38 | gc-nh4eqz (#234) | run fork CI on GitHub-hosted runners, sized for lanes that execute there | unchanged |
| 39 | gc-due3fr (#219) | scope control-dispatcher wakes, read the ready set as core rows | `BdStore.Ready`'s `q.Fields.project(result)` re-seated after the limit cut of upstream's rewritten tail (#10429) |
| 40 | gc-x647oo (#236) | route gc bd read verbs on the deployment layer | unchanged |
| 41 | gc-dnzugu (#239) | control dispatchers take the native store | unchanged |
| 42 | gc-163b32 (#242) | refuse to fork when supervisor.toml requires a service manager | unchanged |
| 43 | #243 | native listings skip the count aggregates Bead never carries | unchanged |
| 44 | gc-2c1aw (#202) | create a dispatched order root carrying its order-run label | comment-only merge on `wispRootHasOpenWork` with #6942; the label-at-create root and upstream's age bound compose |
| 45 | gc-oh4e2p (#232) | key the transcript ambiguity check on work_dir | unchanged |
| 46 | gc-2ddu7 (#195) | keep a starting session out of another session's checkout | unchanged |
| 47 | gc-ysf8tb (#215) | find a keyed Claude transcript filed outside the work_dir folder | unchanged |
| 48 | #244 | native listings leave closed rows out through ExcludeStatus | unchanged |
| 49 | gc-ciew5u (#249) | start no run tailer on a run cancel | unchanged |
| 50 | gc-7b6msw (#247) | keep every connection a burst returns | unchanged |
| 51 | gc-6dntzs (#251) | add the repository architecture document | unchanged |
| 52 | gc-buhh8z (#255) | tell agents how mail wakes its reader | unchanged |
| 53 | gc-3znzo8 (#253) | never pour bead by bead after a batch error | unchanged |
| 54 | gc-7ezmz5 (#263) | free the not-ready budget test from host speed | unchanged |
| 55 | gc-1kmlit (#260) | stop the bd-child kill tests racing bd's start | unchanged |
| 56 | gc-9calqy (#261) | probe the bead store only where bd serves it | unchanged |
| 57 | gc-emhlct (#256) | put role prompts in Claude's system prompt and quiet caller wakes | reworked on upstream #6628; see the note below the table |
| 58 | gc-44dop8 (#262) | stop a start-lock test racing its lock holder | unchanged |
| 59 | gc-5jv1o3 (#267) | free the slow-setup test from host load | unchanged |
| 60 | gc-ifbqzk (#257) | send a reply's notice to the session it reached | unchanged |
| 61 | gc-wj4c7b (#266) | shorten live pump test socket paths on macOS | unchanged |
| 62 | gc-s1p4dv (#264) | keep screen test sockets off TMPDIR | unchanged |
| 63 | gc-datp57 (#270) | free default-branch probe tests from load | unchanged |
| 64 | gc-6c9x1r (#305) | reserve the CPUs the Go format check uses | unchanged |
| 65 | gc-ol92gk (#288) | free lsof probe tests from host load | unchanged |
| 66 | gc-5unw5t (#278) | restore the git template's deleted entries | unchanged |
| 67 | gc-2ipyrh (#291) | keep the pane of an agent that exits at once | unchanged |
| 68 | gc-65uh4x (#292) | free graph workflow tests from host load | unchanged |
| 69 | gc-wprmai (#273) | free a released file lock even mid-fork | unchanged |
| 70 | gc-yxupon (#289) | free the custom-types heal test from load | unchanged |
| 71 | gc-c7knco (#304) | reserve the CPUs the property sims use | unchanged |
| 72 | gc-xwzbnd (#276) | free the ralph infra-retry tests from load | unchanged |
| 73 | gc-fxw3ug (#285) | clear inherited BD_* variables in test setup | unchanged |
| 74 | gc-cz1hec (#284) | find a long-path controller socket on macOS | unchanged |
| 75 | gc-xpnop0 (#280) | tell a live order run from one that has ended | unchanged |
| 76 | gc-iil2hu (#306) | hold every ordinary file lock as a File | unchanged |
| 77 | gc-b110xy (#296) | accept owner-only DACLs for SDDL-aliased SIDs | unchanged |
| 78 | gc-44q3x1 (#287) | free the dolt identity retry test from load | unchanged |
| 79 | gc-on1kh2 (#277) | name the store gc routes a bead id to | unchanged |
| 80 | gc-bs82ij (#294) | keep a store open's env out of the tmux server | unchanged |
| 81 | gc-1yxhxr (#293) | ignore bash's setpgid race line on macOS | unchanged |
| 82 | gc-3zov2j (#279) | keep every value of a repeated --status or --id | unchanged |
| 83 | gc-0403iv (#309) | retry a graph apply after a write conflict | unchanged |
| 84 | gc-7jt7fb (#268) | let an agent choose to prune its worker_dir | dashboard bundle rebuilt over upstream's; spec, clients and schema docs regenerate with no diff |
| 85 | gc-nflgxl (#315) | read flags given before the verb as bd does | unchanged |
| 86 | gc-rj5nn1 (#312) | keep cmd/gc's large test actions inside a 16 GB host | unchanged |
| 87 | gc-tca7z2 (#316) | correct a waiver test's gh module claim | unchanged |
| 88 | gc-5c0na6 (#311) | nudge a session once for each bead handed to it | unchanged |
| 89 | gc-ph5ddl (#313) | read the exit status of a pane tmux did not reap | unchanged |
| 90 | gc-tigoiu (#319) | keep nested work when gc removes a worktree | unchanged |
| 91 | gc-s2tt15 (#320) | skip converged-stamped roots at startup | unchanged |

**gc-emhlct (#256).** Upstream #6628 and the carry both decide what a
resume types, in the same functions. The merged shape, in
`cmd/gc/startup_prompt_delivery.go`:

- `startupPromptSource` is the union: upstream's `HookEnabled` and
  `ClientProviderChat`, the fork's `Fork`, `ConversationHasSystemPrompt`
  and `CallerWake`, and one `Beacon`. `TemplateParams.Beacon`, its
  projection and the `phase2Beacon` test helper are upstream's now and
  left the carry.
- `roleSuppliedByHook()` is upstream's, unchanged.
- `resumeNudge()` keeps the fork's rule: a conversation that began with
  the prompt in its system prompt is typed the opener, or nothing on a
  caller's wake; any other conversation goes to `replayNudge()`.
- `replayNudge()` gained upstream's branch: where the hook supplies the
  role, the turn is the beacon and the configured nudge, the beacon alone
  with no nudge, and nothing when the startup prompt is suppressed.
  Otherwise the prompt is replayed, as before.
- `resumeStartupPromptPlan(src)` is upstream's name for what the fork
  called `resumePlan()`: the system-prompt resume plan where the launch
  passes the file, else `replayPlan()`.
- The fork had replaced the worker resolvers' `applyTo`
  (`session_startup_prompt.go`) with a launch hook that resolves the
  session as the controller does; that stays, and the hook now also
  reads `HookEnabled` for the provider it launches
  (`config.AgentHasHooks`), as upstream's resolver did.

Two outcomes exist in neither parent and are pinned by the new
`TestReplayNudgeHookSuppliedRoleFollowsTheCallerWakeRule`: a hook-supplied
role woken by a caller alone types nothing on the reconciler's path too
(upstream typed the beacon and nudge), and a CLI or API launch of such a
session with work waiting types the beacon and nudge (upstream's worker
resolvers typed nothing, having no beacon). Both follow SESSION-START-034.
Neither occurs in this city, which runs no opencode or mimocode; a
provider with both a system-prompt file flag and a per-turn hook takes the
system-prompt branch. For Claude on tmux every resume case types what it
typed before the sync.

One upstream test file is edited: `cmd/gc/startup_prompt_hook_role_test.go`
called `controllerState.ApplyStartupPrompt`, which the carry removed. Its
CLI and API legs now go through `callerResume` and `PlanSessionLaunch`,
and the ACP test gives those legs a runtime that routes ACP, because the
fork's launch hook resolves like the controller and refuses ACP on a
runtime that cannot route it. No assertion changed. The fork's calls of
`phase2TemplateParams` follow upstream's rename to
`phase2TemplateParamsWithHooks`, and `resolvePhase2TemplateFor` serves
both upstream's hooks variant and the fork's runtime variant.
SESSION-START-032 and 034 and `docs/guides/what-an-agent-reads.md` say
that a hook-supplied role is not replayed. `docs/reference/config.md` and
the schema files were regenerated.

## Dropped because upstream covers it

None. No commit in the range absorbs or supersedes a carry.

## Shed on the operator's ruling (2026-12-30)

| Carried commit | Why not load-bearing here | Residual risk |
|---|---|---|
| gc-dqn8l (#157) stop reprinting the always+fresh advisory on every command | `gc config show` on the live city prints no always+fresh advisory: the only `mode = "always"` session, mechanik, uses `wake_mode = "resume"`. Upstream has not fixed it | The day a named session is configured `mode = "always"` with a fresh wake mode, the seven-line advisory prints on every gc command until the 15-line fix is carried again |

Not offered again, because they were offered and kept on 2026-12-27 or
2026-12-29 and no fact changed in range: #243, gc-tca7z2 (#316), gc-1yxhxr
(#293), gc-b110xy (#296), gc-ph5ddl (#313), gc-iil2hu (#306). gc-3zov2j
(#279) stays under the standing ruling to wait for beads PR 8477, which is
still open and not in v1.5.1.

## Trimmed

None.

## Consolidated (SQUASH and moves)

None. Replay and review fixups were autosquashed into their owners. The
BUILD-file policy hunks stay with their owners as before: the `cpu:8` tags
(gc-6c9x1r, gc-c7knco), the memory booking and the patch export
(gc-rj5nn1).

## Regenerated artifacts

- **Command census**: upstream minted no id in range (`next_id` 219) and
  the fork mints none: the ledger and its mirrors equal upstream's
  (`gen-command-census -check` clean).
- **Storeclass baseline**: upstream's files did not change. The same four
  `cmd/gc` ceiling rows as on the last two syncs, upstream to this tree:
  cap-assert 98 to 100, raw-field 177 to 181, raw-param 1073 to 1090,
  raw-result 268 to 280. No sealed-package row.
  `go test ./analyzers/storeclass/...` passes.
- **Resource census**: the same rows as on the last two syncs, over
  upstream's 789: new row `internal/pidutil/vanish_darwin_test.go`
  (subprocess 1); changed rows `cmd/gc/beads_provider_lifecycle_test.go`
  (fixed_sleep 4 to 3, subprocess 51 to 50) and
  `internal/api/handler_status_scoped_store_test.go` (fixed_sleep 5 to 4,
  subprocess 4 to 3). No count grows.
- **cipolicy**: `expectedCIExecutionHash` is unchanged
  (`f6a4922d24ec05fa3b961c4fa927aa537ee6bfabd511f3442b9f0ad0918f727a`):
  upstream did not touch `ci.yml`. The nightly hash is upstream's.
- **Requirement ids**: upstream minted none in range; its newest are still
  SESSION-START-030 and SESSION-WORK-005. gc-2ddu7 holds 031, gc-emhlct
  032 to 034 and gc-7jt7fb SESSION-WORK-006. Open fork PR #322 adds
  SESSION-WORK-007 and #321 SESSION-ID-017, both free.
- **Shared counters**: `doctorCityStoreCheckCount` 28 against 28
  registered names; the doctor names golden is upstream's plus
  `prompt-session-values`. The tmux test manifest has no duplicate line.
  Root `AGENTS.md` is 19,973 bytes of the 20,000 budget. `go.mod`,
  `go.sum` and `deps.env` equal upstream's.
- **Generated API and docs**: for gc-7jt7fb, `genschema`, `genspec`,
  `gen-client.sh` and `openapi-ts` leave no diff over the merged files;
  the dashboard bundle was rebuilt with npm on node 26.13.1, where Bazel
  pins another major (typecheck and 944 Vitest tests pass).
- **Bazel BUILD files**: hand-synced (no bazel on the rebase host), 33
  files, with the gazelle-emulating checker at 0 findings on pure upstream
  and on this tree (85 before the commit). Every changed line equals the
  2026-12-29 commit's: the shed commit owned no BUILD row, and upstream's
  archive rename touches no line the fork changes. BUILD files for
  `internal/tomledit` and `internal/worktree/removalboundary`, six root
  filegroup labels from `repo_tree.py` (289 to 291 packages), three
  `tools/darwincheck` labels (emulated). Shard counts are upstream's. 122
  BUILD-, shard- and lane-reading tests in `scripts` pass, and
  `TestBazelGCTestSrcsIncludeEveryUntaggedTestFile` passes. gazelle's exact
  formatting, nogo, sandbox `data` inputs and `MODULE.bazel.lock` stay
  unverified until CI runs.

## Review outcome

One independent reviewer read the rebased tree against the old carried
commits and against upstream without the replay's reasoning, by range-diff
and by reading both sides of each changed commit. No must-fix. Confirmed by
reading both sides: the projection in gc-due3fr covers both row-returning
paths of `BdStore.Ready` and runs after the veto; gc-2c1aw's
label-at-create root composes with upstream's age bound (age counts from
the root's create, and a `molecule_failed` root answers false on either
path); `nil` is the right predicate in gc-7s8mo's test, and the production
call sites of the open-work gate are the same set and arguments as
upstream's; no leftover of gc-dqn8l; every counter above; for Claude on
tmux, gc-emhlct types the same in every resume case as before, and
`gc prime --hook` cannot give a system-prompt session the role or
upstream's new skills appendix twice at SessionStart.

Fixed after the review, all in gc-emhlct:

- The launch hook overrode the source's provider and transport with the
  session's but left `HookEnabled` as the template's; it now asks
  `config.AgentHasHooks` for the launched provider.
- SESSION-START-032 and 034 and `docs/guides/what-an-agent-reads.md` said
  every resume outside the system-prompt channel replays the prompt; they
  now except a hook-supplied role.
- The two new outcomes of `replayNudge` had no test; see the note above.
  Two comments in upstream's test file gave a reason for the empty worker
  turn that no longer holds here, and were corrected.

Open notes, not changed:

- The reviewer did not read the #10429 `hook_claim_*` tests,
  `cmd_prime_skills_test.go` or #10422's override tests in depth; they
  pass in the gate.
- Upstream #3426's dialog dismissal is written from the legacy recycler
  only, so it does nothing on a v2 city. An upstream fact.
- The open notes of the 2026-12-29 ledger stand unchanged (the two verb
  finders in `cmd/gc`, the `-C` and `--db` rows in
  `bd_command_word_test.go`, the context-bound view and the fork's direct
  reads).

## Gate results

Run on the rebase host (macOS, Go 1.27.5, no bazel) as one detached, niced
job at host load 20 to 37, on the tree before the three review fixes:

- `golangci-lint` 2.14.0 over the packages the fork changes: 0 issues.
- Every package except `cmd/gc` and `internal/worker/workertest`: 234
  packages pass, none fails.
- The whole of `cmd/gc`: passes (2,845 s).

No red, so nothing was paired. The review fixes that came after touch five
files (`session_startup_prompt.go`, `startup_prompt_delivery.go`,
`startup_prompt_hook_role_test.go`, one guide, `REQUIREMENTS.md`); on the
final tree `go build ./...`, `go vet ./...` and the startup-prompt,
launch-hint and manager-start tests of `cmd/gc`, `internal/session` and
`test/docsync` pass. Also on the final tree: `gen-command-census -check`,
`go test ./scripts/cipolicy ./test/docsync`, the storeclass generator
without `-write` and the resource census test. Earlier in the run:
`go vet -tags integration ./cmd/gc ./internal/... ./test/...` and
`GOOS=windows go build ./...`, both clean.

Not verified here: anything Bazel (nogo, sandboxed test inputs, gazelle's
formatting, `MODULE.bazel.lock`), the Linux lanes, and the
integration-tagged suites, which were vetted but not run.

## Not carried, on purpose

- **Open fork pull requests** (two, on 2026-12-30):
  - #321 (gc-9wmo0e): KEEP. No upstream commit in range touches its nine
    files, the three sites it changes still use `SessionQualifiedName`
    upstream, and its change merges onto the new upstream with no
    conflict. SESSION-ID-017 is free.
  - #322 (gc-11ajr3): KEEP. It builds on gc-7jt7fb and gc-tigoiu, both
    unchanged in source. #6628 and #3426 touch `internal/config/config.go`,
    `docs/reference/config.md` and the schema files beside its hunks:
    regenerate `config.md` and the four schema files after its merge-in
    instead of trusting the textual merge. SESSION-WORK-007 is free.
  - Both are built on the 2026-12-27 fork main and need a merge-in across
    two rewrites whatever upstream did. Both heads had red checks; not
    investigated.
  - #323 was closed on 2026-12-30 as supplanted by beads v1.5. #324 was
    closed on 2026-12-31 (UTC): its five commits are upstream #10422,
    #10425, #10433, #10441 and #10444, all in this range.
- **`origin/upstream-pr/*`**: `9088c1b2fd` (gc-ph5ddl re-cut for
  upstream) and `run-cancel-starts-no-tailer` (gc-ciew5u) still merge into
  the new upstream with no conflict; #3426 and #10425 touched the tmux
  files of the first, so re-read it before sending. `sigpipe-trio`
  conflicts in four core-pack files, as it did with the old base. None has
  an upstream pull request. The operator parked upstream offers on
  2026-12-27.
- **Open upstream pull requests on the ground of a carry**: of the 31 the
  earlier ledgers list, #6628 merged (in this range) and 30 are still
  open. New: #10431 (open), which sets `ExcludeStatus: ["closed"]` in
  `listPlan` for local stores, the ground of fork PR #244; when it merges,
  #244 is a drop candidate. #10434 (open) shares files with gc-wprmai,
  gc-ol92gk and gc-x647oo. beads PR 8477 (gc-3zov2j) is open.
- **Upstream past the pin**: `upstream/main` moved two commits during the
  run (`3c70df057` #10463, docs; `fcd6c055e` #10466, the v1.6.1
  changelog section and its bundled-pack pin). They are not in this sync.

## Operational notes for the cutover build

Read from upstream's code and docs unless marked; nothing here was
exercised on a running city. The deployed binary is still on beads v1.4.2,
so the notes of the 2026-12-29 ledger about `gc bd` store flags, the
shared-store guard, the bd inventory, claims, orders, doctor checks, Codex
nudges and the service PATH all still apply to this cutover and are not
repeated.

- **gc-toolkit must stop passing `--db` and `-C` to `gc bd` before this
  binary is deployed** (2026-12-29 ledger, first note). Its moves were in
  flight on 2026-12-30; this sync did not check the pack.
- **bd is v1.5.1 final.** The town's `build-optimized.sh` reads
  `BD_VERSION` from `deps.env`, and there is no `build-pins.env` beside it
  (read on this host), so the build takes v1.5.1 by itself. v1.5.1 over
  rc.2 fixes a root-password race on proxied-server workspaces only, which
  this city does not run.
- **Upstream's documented upgrade** (`761b9c383` #10451,
  `docs/` bd 1.5 upgrade steps): stop the city and back up the city
  directory and each rig's `.beads`; install the new gc and the new bd
  together; `gc start`, which prints one `bd schema:` line per database;
  run each printed command (for a server-mode store with no Dolt remote,
  plain `bd migrate schema`, once, with the city left running); start the
  city again and run `gc doctor --check bd-schema`. This agrees with the
  2026-12-29 ledger's order (new gc first, migration last). Between the
  first start and the migration, bd 1.5.1 refuses every write on a v74
  store; whether `gc start` completes in that state was not established,
  so treat the window as an outage and migrate at once. The migration is
  one-way: afterwards bd 1.4.x refuses the store unless
  `BD_IGNORE_SCHEMA_SKEW=1`, and a rollback of gc loses the native store.
- **Seven databases** on the one managed server (`lx`, `gc`, `tk`, `sl`,
  `su`, `ss`, `gf`), none with a Dolt remote (read on this host), so seven
  plain runs. The only bd on PATH is `~/.local/bin/bd` (1.4.2).
- **Until each store is at v75 the native store is off** and gc serves the
  store through bd; the native-path carries do nothing until then
  (gc-cvl9w, gc-d43dp4, gc-due3fr, gc-x647oo, gc-dnzugu, #243, #244,
  gc-7b6msw).
- **No fleet restart is expected from this range** (inferred from the
  inputs): `fingerprint.go`, `internal/hooks`, the provider overlays and
  the pack files are untouched. #6628 changes only the opencode and
  mimocode profiles.
- **Claude Code dialogs**: this host runs Claude Code 2.1.358, whose
  workspace-trust dialog the deployed binary does not answer;
  `cbae7e8b4` #10441 does. gc no longer types a nudge into an open
  permission, question or plan dialog: the nudge is refused and the
  dialog shows as a pending interaction (`1df9adfee` #10425).
- **`gc hook --claim`** (`828eafece` #10429): work whose blocker closed
  with `gc.work_outcome=blocked` is no longer claimed, and withheld rows
  are read past in up to three rounds. A check that cannot be read exits
  1 or 2 with no drain result; treat it as unknown and re-claim.
- **Orders** (`42302d9a7` #6942): an unclaimed root-only order wisp stops
  holding its order's gate after max(2 x interval, 30 minutes), and the
  order pours again. The old root is not closed; clear one with
  `gc order sweep-tracking --include-wisps <order>`. With gc-2c1aw the
  root carries its label from creation, so the age counts from its
  create.
- **Gate scripts** (`f1f8a4b7b` #10458): convergence and ralph check
  scripts run with the supervisor's HOME, not the city directory. The
  pack's three check scripts read `GC_CITY_PATH` and keep working.
- **From the carry**: the always+fresh advisory is no longer suppressed
  (gc-dqn8l shed); the live config emits none today.

## For the next sync

- `conflicts.txt` over-reports: the enumeration skips each conflicting
  commit, so a later commit that builds on it conflicts too (gc-2ipyrh
  and gc-tigoiu here). Count the first conflict of each chain.
- When upstream lands code under names a carry already uses (`Beacon`,
  `resumeNudge`), git merges part of it silently: look for duplicate
  declarations and for upstream's new tests calling what the carry
  removed before trusting a clean build of the non-test packages.
- Upstream #10431, when merged, makes fork PR #244 a drop candidate.
- When gc-toolkit has moved off `--db` and `-C`, the `-C` and `--db` rows
  in `bd_command_word_test.go` can go.
- When the stores are at v75, re-measure #243.
