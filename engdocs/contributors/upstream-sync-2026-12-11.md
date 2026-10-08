# Upstream sync 2026-12-11: carried-commit ledger

Rebase of the fork's carried commits from upstream base `c377651cb`
(2026-11-23, upstream #9437) onto `upstream/main` `77bf378d1` (2026-12-11,
upstream #9979). 222 upstream commits came in (1,212 files, +139.3k/-5.7k
lines). The old fork tip was `90045eb73`: 85 commits over the old base, of
which 81 were carried commits (the 63 of the last sync and 18 fork pull
requests merged since) and four were the storeclass baseline, the resource
census, the BUILD sync and the ledger.

The operator's instruction for this sync was the standing one: carry less.
Drop whatever upstream covers, shed what this city does not use, and fold a
commit that fixes another carried commit into it. Each carried commit was
evaluated against the whole of the new upstream by four independent audits,
plus a consolidation map, an upstream briefing and an open-pull-request
audit. The operator then ruled on every shed candidate. The result on branch
`sync/upstream-2026-12-11` is 65 carried commits, three regenerated artifacts
(storeclass baseline, resource census, Bazel BUILD sync) and this ledger: 69
over `upstream/main`. The carry against upstream fell from 32,814 added lines
to 24,795 (ledgers excluded), and from 551 changed files to 375.

Of the 81: four were dropped because upstream covers them, seven were shed
whole, five were folded into the commit they extend, and six were trimmed.
Of the 65 that remain, 23 changed in this sync and 42 replayed unchanged
apart from context.

Commits are cited by bead id and fork pull-request number, not by SHA: the
fork's SHAs are rewritten on every sync. Upstream commits are cited by SHA
and pull-request number. Verdict key as in the earlier ledgers: **KEEP**,
**DROP-ABSORBED**, **DROP-SUPERSEDED**, **DROP-OBSOLETE**, **REWORK**,
**REGENERATE**, **SQUASH**, and **SHED** (not covered upstream, dropped
because it is not load-bearing in this city, with the residual risk
recorded).

## What changed upstream (the parts that touched the carry)

- **beads v1.3.4 to v1.4.0** (`f96e01180` #9973, `8be81cb2b` #9972,
  `e02c9ac3a` #9968, `d3a7ad652` #9963, `4bc12db54` #9965): gc links beads
  1.4.0 and refuses a bd outside `>= 1.4.0, < 1.5.0`. It does not migrate a
  store a bd 1.3.x wrote; see Operational notes. For the carry: the #245
  source patch no longer applies (shed), `ListRequest.ExcludeStatus` exists
  (#244 was re-expressed on it), gc scrubs `BD_ALLOW_MIGRATE` and
  `BD_ALLOW_REMOTE_MIGRATE` from its bd children and a new
  `TestDirectOpenWithholdsAmbientBDAllowMigrate` pins that (gc-5pexef), and
  a pre-1.2.0 bd fallback is dead code.
- **Order retention sweep rewritten** (`d61eaa73e` #9261, `357b1c374`
  #8619): gc-7s8mo was re-landed on the new sweep signatures.
- **Session start paths** (`c3e9e85bf` #8229, `76bf54cac` #9431): starts go
  through the `...WithWitness` forms under a new `runtimelease` lint; a warm
  reuse (`reuseExistingRuntime`) commits a start that launched nothing;
  implicit agents resolve their prompt through `startupPromptTemplate`.
  gc-2ddu7 and gc-emhlct follow all three.
- **Worktree pruning** (`e0d802076` #9321 and #9656): the drain-ack prune was
  narrowed to pool-managed and unnamed sessions. gc-9hy4l's liveness gate was
  re-threaded through it.
- **Control dispatcher demand** (`9e96de104` #9736): the label loop moved
  into `controlReadyLabelExcluded`, which the demand floor also calls, and a
  new test pins that only `human`, `hold:mayor` and `hold:external` are
  held. This is the opposite of gc-uyshxy (shed).
- **Compact integrity gate** (`1538ad26e` #6842): upstream covers the
  HEAD-proven mixed case; gc-i52hj keeps one arm.
- **Config validation** (`[beads.resilience]`, stalled-beads checks,
  `ValidateK8sSecretProjection`): new checks that gc-x647oo's deployment
  layer had to take in.
- **Windows and Darwin compile gates** (`0d1d4a2d0` #9741, `be2ffccd9`
  #9858): every carried Go file must build for Windows; checked with
  `GOOS=windows go build ./...` at each replay break.
- **Test files moved or reshaped under a carry**: the fan-out test moved to
  `scripts/git_test_env_fanout_test.go` (`13d0b1e1e` #9600, gc-vf5swy); the
  stale-server classifier takes a pid (`686ecd59a` #9793, gc-92bf3j).
- **Upstream landings on the ground of a carry**: `20dfdcfb6` #7913
  (gc-7kea9), `517ec7971` #9347 (gc-hvk4ub), `2928014f0` #6034 (gc-5cq3k3),
  `572f981c6` #9452 (gc-3fs0v), `b23d0b941` #9693 (the `test-slice.sh` hunk
  of gc-d760o), `a052e2287` #8566 (the Ready blocker read behind gc-d43dp4's
  pushdown).
- **CI**: `ci.yml`, `nightly.yml` and `scripts/cipolicy/policy.go` all
  changed (`0e926b1f9` #9854 and four others); a new `k8s-kind-smoke.yml`
  has a hardcoded Blacksmith runner label.
- **Pins**: beads v1.3.4 to v1.4.0. Go 1.27.4, Dolt 2.6.0, golangci-lint
  2.14.0 and Node 24.22.3 unchanged.

## Carried commits

In replay order. "unchanged" means the patch replayed with no change beyond
context.

| # | Bead / PR | Purpose | Status this sync |
|---|---|---|---|
| 1 | gc-119r | doctor's session-bead-id heuristic excludes slash-bearing strings | unchanged |
| 2 | gc-4kq5vc | pass `SSH_AUTH_SOCK` through to agent sessions | unchanged |
| 3 | gc-t4pi | skip embedded-Dolt tests on a CGO-less bd | holds gc-m4nkfd (#265): the classifier lives in `beadstest` and six more tests skip through it; see Consolidated |
| 4 | gc-beez (#104) | normalize managed Codex hooks after overlay staging | unchanged |
| 5 | gc-wq7t4 (#111) | tmux activity-window ceiling test synchronizes on output | unchanged |
| 6 | gc-zppbzq (#250) | a city-level `scope = "rig"` order is expanded per rig | unchanged |
| 7 | gc-8o8un (#118) | reload accept-refresh test no longer deadlocks the binary | unchanged |
| 8 | gc-l2c6v (#122) | `tickDebouncer.cancelPending` race | unchanged |
| 9 | gc-rfxju | reject nameless pool routes | unchanged |
| 10 | gc-5fdrr (#144) | a closed legacy holder's session name is released to its configured identity | unchanged |
| 11 | gc-i52hj (#147) | compact integrity gate defers on a writer race | reworked: see the note below the table |
| 12 | gc-6a6vz (#155) | bounded order-history read is store-complete | unchanged |
| 13 | gc-8jrtx (#156) | timing tests hardened for fleet load | holds gc-0dzmj (#178), the doctor fix-timeout bound |
| 14 | gc-dqn8l (#157) | named-session advisory no longer printed on every command | unchanged |
| 15 | gc-gf1l6 (#162) | detached-orphan lane `merge_result` and step guards | comment-only merge onto upstream's reworded doc comment (`b5ccb917b` #9776) |
| 16 | gc-4q9z5 (#168) | city.toml edits keep comments and `orders.overrides` (`internal/tomledit`) | unchanged |
| 17 | gc-ygqk7 (#171) | doctor accepts `idle_timeout=0` | unchanged |
| 18 | gc-9hy4l | worktree pruning gated on live-session liveness | reworked: the drain-ack liveness gather sits inside upstream's pool-and-unnamed block (#9321); three new upstream test calls take the liveness argument; `newDrainAckPruneSeat` stubs a clean scan; the indeterminate-scan test uses a pool-managed seat |
| 19 | gc-f3k8d (#183) | cascade nudge: queue delivery with `--reference-bead` | unchanged |
| 20 | gc-d760o | `grep -q` pipefail SIGPIPE class in shipped scripts | trimmed and partly absorbed: see Trimmed |
| 21 | gc-c9upz (#164) | reinstall golangci-lint when it is not the pin | unchanged |
| 22 | gc-cvl9w (#187) | native `ChildrenOfAny` and batched convoy member resolution | trimmed: see Trimmed |
| 23 | gc-ymv5j4 (#208) | open-work guard and spec-sidecar close list only open members | unchanged |
| 24 | gc-7s8mo (#209) | watchdog sweep honors a run's recorded timeout | reworked and trimmed: on upstream's rewritten sweep; the flag is gone; holds gc-mynrp7 (#258) |
| 25 | gc-0mue2i (#210) | converge closed workflow roots that list no steps | unchanged |
| 26 | gc-2st54j (#204) | share each store's in-flight gate index read across the pass | unchanged |
| 27 | gc-stxs1f (#198) | isolate HOME in the legacy-transcript API test | unchanged |
| 28 | gc-8g3jj (#192) | fail a backup sync that exits 0 without committing its manifest | unchanged |
| 29 | gc-92bf3j (#205) | cmd/gc test temp dirs stay under the per-run root | reworked: upstream's pid-taking stale-server classifier (#9793) with the `underGoTempDirRoot` guard |
| 30 | gc-dd0bdr (#221) | workdir test keeps the caller's city path out of assertions | unchanged |
| 31 | gc-dz7j6r (#203) | gitcred fixture group | unchanged |
| 32 | gc-1ghh2b (#220) | script fixtures stay off Homebrew's network | unchanged |
| 33 | gc-vf5swy (#201) | `test-local-parallel` jobs run in a non-login shell | reworked: its test hunk moved into upstream's `git_test_env_fanout_test.go` (#9600) |
| 34 | gc-k0n2xi (#223) | closed named-session index cached across demand passes | one new upstream test call takes `, nil` |
| 35 | gc-ewcrp6 (#212) | pre-commit hook passes on the bazel-less macOS host | `lint-changed-go` sits before upstream's new `lint-targets`; the TESTING.md row follows upstream's reworded one |
| 36 | gc-d43dp4 (#231) | the API graph walk reads children through `ChildrenOfAny` | trimmed: see Trimmed |
| 37 | #237 | darwin zombie state from `kinfo_proc` | unchanged |
| 38 | gc-5pexef (#235) | native Dolt opens keep `BEADS_` / `BD_` env slots | reworked: `emptyReadsAsUnset` is false for upstream's `BDMigrateConsentEnvKeys` (#9963), so those two keys spend a slot per open again |
| 39 | gc-nh4eqz (#234) | fork CI on GitHub-hosted runners | reworked: new CI hash; the owner-id guard added to the `route` job of upstream's new `k8s-kind-smoke.yml` |
| 40 | gc-due3fr (#219) | control dispatcher wake scope and core-row ready reads | trimmed: see Trimmed |
| 41 | gc-x647oo (#236) | `gc bd` passthrough fast path | reworked: upstream's resilience and stalled-beads duration checks use the deployment layer's `d.check` / `d.warnings` form and `ValidateK8sSecretProjection` runs inside `validateDeploymentLayer`; holds gc-is6twj (#274) |
| 42 | gc-dnzugu (#239) | control dispatchers take the native store | reworked: `NativeDoltOpenEnvDigest` follows upstream's `BDAllowMigrate` block and leaves that key out |
| 43 | gc-163b32 (#242) | refuse a supervisor fork outside its service manager | unchanged |
| 44 | #243 | native listings skip count aggregates | unchanged |
| 45 | gc-2c1aw (#202) | order root carries its labels from creation | unchanged |
| 46 | gc-ycww6 (#193) | `gc hook --claim` StepReminder on a held claim | unchanged |
| 47 | gc-oh4e2p (#232) | transcript ambiguity check keyed on `work_dir` | unchanged |
| 48 | gc-2ddu7 (#195) | keep a starting session out of another session's checkout | reworked: on upstream's warm reuse (#8229) the prepared start reads the recorded launch work dir and writes no launch record; requirement row stays SESSION-START-029 |
| 49 | gc-ysf8tb (#215) | keyed Claude transcript lookup outside the `work_dir` folder | unchanged |
| 50 | #244 | native listings leave closed rows out | reworked: see the note below the table |
| 51 | gc-ciew5u (#249) | dashboardbff starts no run tailer on a run cancel | unchanged |
| 52 | gc-7b6msw (#247) | doltpool keeps every connection a burst returns | unchanged |
| 53 | gc-6dntzs (#251) | the repository architecture document | holds gc-ls6b4x (#269), the domain entries |
| 54 | gc-buhh8z (#255) | the core gc-mail skill says how `--notify` wakes a reader | unchanged; offered as a shed and kept |
| 55 | gc-3znzo8 (#253) | never pour bead by bead after a batch error | new since the last sync; unchanged |
| 56 | gc-7ezmz5 (#263) | herdr not-ready budget test freed from host speed | new; unchanged |
| 57 | gc-1kmlit (#260) | bd-child kill tests no longer race bd's start | new; unchanged |
| 58 | gc-9calqy (#261) | doctor probes the bead store only where bd serves it | new; unchanged; offered as a shed and kept |
| 59 | gc-emhlct (#256) | agent prompts go in Claude's system prompt | new; trimmed to tmux and reworked: see Trimmed |
| 60 | gc-44dop8 (#262) | start-lock test no longer races its lock holder | new; unchanged |
| 61 | gc-5jv1o3 (#267) | runtime/exec slow-setup test freed from host load | new; unchanged |
| 62 | gc-ifbqzk (#257) | a reply's notice goes to the session it reached | new; two comments follow upstream `cf5b4ad95` #9470 |
| 63 | gc-wj4c7b (#266) | herdr live pump test socket paths shortened on macOS | new; unchanged |
| 64 | gc-s1p4dv (#264) | screen test sockets kept off TMPDIR | new; unchanged |
| 65 | gc-datp57 (#270) | default-branch probe tests freed from load | new; unchanged |

**gc-i52hj (#147).** Upstream's `run.sh`, its Go test file and its doc were
taken whole, and one fork arm was added before the
`integrity_defer_blocked_by` block: a same-count hash drift that the removal
proof explains defers instead of quarantining. `compact-gain-drift-proof.sh`
is upstream's plus the fork's two removal functions (the carry had deleted
`gain_drift_is_additive_only`, which upstream's arms call). Two upstream
"Quarantines" tests assert the fork's defer. The arm fired once in about five
weeks of logs; without it that run is a quarantine a person has to clear.

**#244.** The carry pushed a comma list of not-closed statuses. beads v1.4.0
has `ListRequest.ExcludeStatus`, so `nativeListExcludedStatuses` in
`internal/beads/native_list_plan.go` now sends `closed` for the default
listing and `closed` plus `in_progress` for gc's "open". A row with a custom
status is listed again, as upstream lists it. A reader over http refuses
`ExcludeStatus` when the server does not advertise `issues.list.filters`,
and there is no fallback: a hosted store older than the linked client would
fail default and "open" listings. This city reads Dolt directly.

## Dropped because upstream covers it

| Carried commit | Verdict | Upstream | Evidence |
|---|---|---|---|
| gc-7kea9 (#188) a live session's `currently_processing` bead counts as owned | DROP-SUPERSEDED | `20dfdcfb6` #7913 | the same guard, narrower, with 18 tests the fork's wider guard would fail. Lost: a replacement not yet awake at sweep time, a claim on an `open` bead, and a named or manual session's pointer. The pool replacement shape that motivated the carry is covered |
| gc-hvk4ub (#228) stop an abandoned pack doctor script and its process group | DROP-SUPERSEDED | `517ec7971` #9347 | the script runs under `exec.CommandContext` with `execgrace.Apply`. Lost: the runner's own synchronous SIGTERM. Read from the code, not reproduced: when the abandoned check is the last one, `gc doctor` can exit before upstream's signal is sent, and the script runs on |
| gc-5cq3k3 (#216) controller watches only what the config revision hashes | DROP-SUPERSEDED | `2928014f0` #6034 | the watch walk and event loop skip `.git`, `node_modules` and `__pycache__`. Not covered: `.cache`, `state` and `tmp` at a pack root; none exists in the city or its packs |
| gc-3fs0v (#119) drift NFR wall-clock budgets behind an opt-in | DROP-SUPERSEDED | `572f981c6` #9452 | NFR-1 is judged on the fastest of 30 samples. NFR-4's 10 ms average is enforced again; no failure of it was ever recorded |

## Shed on the operator's ruling (2026-12-11)

None of these is covered upstream. Each was presented with its evidence
and the operator chose to stop carrying it.

| Carried commit | Why it was not load-bearing here | Residual risk |
|---|---|---|
| gc-q1ttz (#194) order dispatch budget accrues per patrol interval | the city's cap is 96 over an 88-order ring since 2026-11-23, so the accrual cannot bind; no "budget spent" line in the supervisor log since | the per-arm timing and gate counts in the `dispatch_orders` trace record are gone; a lower cap would spend per pass again |
| gc-ddvrx doctor census-owner-liveness scoped to this city's namespaces | detection only; all 59 ledger rows are `ga-` | the check goes yellow on the gascity rig until gc-toolkit's `doctor/accepted.toml` accepts it |
| gc-klgt8 (#169) `gc bd show` renders cross-store dependency edges | BdStore-only; the city reads through the native store, whose `Get` and `DepList` read stored edges | on a bd fallback, `gc bd show` omits cross-store edges |
| gc-542n4k (#254) migrate keeps an agent's only setting in `agent.toml` | the city has no inline agents and never sets the flag | a `gc migrate` of such an agent drops the setting. Upstreamable as is |
| gc-2n7l9p (#271) skills materialize for the runtime `GC_SESSION` selects | the city sets neither `GC_SESSION` nor `[session] provider` | a session-provider override gets the wrong runtime's skills. Upstreamable as is |
| gc-uyshxy (#259) honor any `hold:<value>`, infer no route | upstream holds `hold:mayor` and `hold:external` exactly and pins the opposite rule (#9736); the operator withdrew the move to `hold:po` on 2026-11-25, so any-value was inert | the `hold-label-routed-to` doctor check is back (the pack guards against its fix in three places); `gc ready --until-unblocked` is gone; a held claim that sorts first can hide the resumable one after a crash |
| #245 two-phase list hydration as a beads source patch | the patch does not apply to beads v1.4.0; the fix is beads PR #8535, merged 2026-12-10 and not in the v1.4.0 tag | side-table aggregation on every filtered native listing until a beads release carries #8535. This one was live in the city's binaries |

Offered and kept (the operator did not select them): gc-buhh8z (#255) and
gc-9calqy (#261). Not offered because its premise failed, and kept: the part
of gc-cvl9w that batches member resolution inside `MembersIn` (about 900
lines); see Trimmed.

## Trimmed

| Carried commit | Removed | Kept |
|---|---|---|
| gc-due3fr (#219) | SHED: the BdStore `--brief` ready arm (`bdstore_brief.go`, `bdstore_ready_brief.go`, their tests) and `cmd/gc/projected_read_flow_test.go`. In the dispatcher trace since 2026-11-29, 27,200 scans took the native leg and none the bd arm. Risk: whole-row `bd ready` scans during a native-store outage | the wake scope (57,423 wakes filtered in the same trace) and the `FieldsCore` projection on the native and caching read path; `dispatch_control_ready_test.go` is upstream's |
| gc-d43dp4 (#231) | SHED: the BdStore `ListQuery.IDs` pushdown (`bdstore_list_pushdown.go`, its tests, the integration test). Upstream batches the Ready blocker read that motivated it (#8566). Not proven: that a bd fallback never happens | `collectBeadGraph` reading through `beads.ChildrenOfAny`, the matching edit of the frozen reference in `internal/api/bead_owner_legs_reference_test.go`, and a test of `distinctNonEmpty` |
| gc-cvl9w (#187) | SHED: the `gc convoy list` batch (`MembersBatch`, `downEdgesBatch`, the progress fan-out, their tests and benchmark); `cmd/gc/cmd_convoy.go` equals upstream's. Risk: `gc convoy list --json` takes 80 s and more at 180 convoys | the native `ChildrenOfAny` with its forwards, and batched member resolution inside `MembersIn` with `CachingStore.GetExactBatch`. The audit had counted the second as convoy-list-only; `MembersIn` has eleven production callers (drain, sling, hook claim, graph, the API convoy handlers), so it was not cut. Its gain is unmeasured |
| gc-7s8mo (#209) | SHED: `--ignore-run-timeouts`; nothing passes it. `honorRunTimeouts` lives only on the per-store sweep, so every upstream sweep signature and test call is unchanged | the watchdog fix: an in-flight run's tracking bead is kept until its recorded timeout passes |
| gc-d760o | SHED: the `escalate.sh` line and the `rebase-resolve-lib.sh` hunks with `TestRebaseResolveLibNoPipefailGrepQ`; nothing gc-toolkit ships sources the lib, and the `escalate.sh` race was reasoned unreachable, not measured. DROP-ABSORBED: the `scripts/lib/test-slice.sh` hunk (`b23d0b941` #9693) | here-string fixes in `notify-claims-stall.sh` and `scripts/test-integration-shard` |
| gc-emhlct (#256) | SHED: its herdr half. Every file under `internal/runtime/herdr` equals upstream's; `runtimePassesSystemPromptFile` accepts only tmux; the herdr test rows, docs and requirement text are gone. The city's `[session]` names no provider, so its sessions run on tmux. Risk: a Claude session on herdr gets its prompt as a replayed first turn, as upstream delivers it | system-prompt delivery on tmux, requirement SESSION-START-030. On upstream's warm reuse (#8229) nothing is launched and the system-prompt record is left standing |

## Consolidated (SQUASH and moves)

| Into | From | Why |
|---|---|---|
| gc-t4pi | gc-m4nkfd (#265) | #265 deleted gc-t4pi's `embeddedDoltUnsupported` and its table test, re-added them as `beadstest.EmbeddedDoltUnsupported` and applied the skip to six more tests. beads v1.4.0 refuses with the identical text |
| gc-8jrtx (#156) | gc-0dzmj (#178) | the same class of fix on the doctor fix-timeout test |
| gc-7s8mo (#209) | gc-mynrp7 (#258) | its three split-strict known-failure rows name tests only gc-7s8mo adds |
| gc-x647oo (#236) | gc-is6twj (#274) | its 12 lines remove a probe cost a call gc-x647oo added to that test introduced |
| gc-6dntzs (#251) | gc-ls6b4x (#269) | it edits only `engdocs/architecture.md`, which gc-6dntzs created |
| BUILD sync commit | BUILD hunks of gc-m4nkfd | BUILD entries are regenerated, one commit |
| resource census commit | `test/test-resource-counts.toml` rows of gc-1kmlit and gc-44dop8 | generated counts are regenerated, one commit |

Replay, trim and review fixups were autosquashed into their owners.

## Regenerated artifacts

- **Command census**: upstream minted 218 (`gc analyze work-record`,
  `97c0c9b3b` #9418). The fork mints none: the ledger and its mirrors equal
  upstream's, `next_id` 219 (`gen-command-census -check` clean).
- **Storeclass baseline**: four `cmd/gc` ceiling rows, upstream to this
  tree: cap-assert 98 to 100, raw-field 177 to 181, raw-param 1076 to 1096,
  raw-result 268 to 280. No sealed-package row, no mint, cache-peel or
  read-marker growth. `go test ./analyzers/storeclass/...` passes.
- **Resource census**: new row `internal/pidutil/vanish_darwin_test.go`
  (subprocess 1); changed rows `cmd/gc/beads_provider_lifecycle_test.go`
  (fixed_sleep 4 to 3, subprocess 51 to 50) and
  `internal/api/handler_status_scoped_store_test.go` (fixed_sleep 5 to 4,
  subprocess 4 to 3).
- **cipolicy**: `expectedCIExecutionHash` is
  `f6a4922d24ec05fa3b961c4fa927aa537ee6bfabd511f3442b9f0ad0918f727a`, the
  hash of upstream's new `ci.yml` with the fork's one `runner-policy` line.
  The nightly hash is upstream's.
- **Requirement ids**: upstream's newest is SESSION-START-028. gc-2ddu7
  holds 029 and gc-emhlct 030. Open fork PR #272 uses 031 and 032.
- **Shared counters**: `doctorCityStoreCheckCount` 26 and "skipped 32 store
  checks", both upstream's. Root `AGENTS.md` is upstream's 19,999 bytes of
  the 20,000 budget; the fork adds nothing to it.
- **Bazel BUILD files**: hand-synced (no bazel on the rebase host), 14
  files, with the gazelle-emulating checker at 0 findings on pure upstream
  and on this tree; `internal/tomledit` gets a new BUILD file, `repo_tree.py`
  its three root filegroup entries and `tools/darwincheck/BUILD.bazel` its
  two targets (emulated: `darwin_check.py` needs `bazel query`).
  `internal/beads` keeps upstream's `shard_count` of 16 and the budget pin
  of 97: `TestBeadsShardsKeepHeavyTestsApart` passes on the fork's test-file
  set at 16, so the fork's deviation of the last four syncs is gone.
  gazelle's exact formatting, nogo and sandbox `data` inputs stay unverified
  until CI runs.

## Review outcome

One independent reviewer read the rebased tree against the old carried
commits and against upstream without the replay's reasoning. No must-fix.
Confirmed by reading both sides: every changed commit is explained by an
upstream change, a named fold or a named trim; the full config load runs
every upstream check once (the 46 duration checks match upstream's by
script comparison); #244's answer set is identical for default, "open",
Live "open", custom-status and ID-narrowed queries; no symbol, flag, key,
golden row, schema or CLI doc line of a dropped or shed commit survives (of
169 files that differ between the old tip and this tree and that upstream
did not touch, 147 equal upstream's and the rest are surviving carries or
named trims); the command census, store-check counts and SESSION-START ids
001 to 030 are right; the CI hash was verified by running
`TestCurrentWorkflowsMatchPolicy`; every pull-request workflow's Blacksmith
label is guarded.

Fixed after the review: two comments that said the request has no
`ExcludeStatus`, and `nativeListRequestsEqual`, which did not compare it
(#244); seven commit messages that described code no longer in their diffs.

Open notes, not changed:

- gc-hvk4ub's drop loses the synchronous SIGTERM; see Dropped.
- #244 has no fallback for a server without `issues.list.filters`; see the
  note under Carried commits.
- The warm-reuse branches of gc-2ddu7 and gc-emhlct in
  `cmd/gc/session_lifecycle_parallel.go` have no test of their own; upstream's
  start-boundary tests pass over them.
- gc-x647oo reorders the full load's warnings and some errors; no test pins
  the order.
- `internal/beads/caching_store_handles.go` still says `GetExactBatch` is
  not the CachingStore's, which gc-cvl9w made false; the `compact/run.sh`
  header does not name the fork's defer arm.
- `internal/api/testdata/split_strict_baseline.tsv` records op `list` for
  the graph-walk read that is `ChildrenOfAny` on the fork; only the manual
  split-strict target would see it.

## Gate results

Run on the rebased tree as one sequential detached job at `nice 19` with
capped parallelism, Go-native because this host has no bazel. The full runs
were on the consolidated tree with the storeclass and census commits, before
the BUILD sync commit, the message rewrite and the review's two comment
fixes and one test-helper fix in #244; the affected tests were re-run on
the final tree.

- `go build ./...`, `go vet ./...`, `GOOS=windows go build ./...` and
  `go vet -tags integration` over `cmd/gc`, `internal/...` and `test/...`:
  clean.
- golangci-lint 2.14.0 over every package the fork changes against
  `77bf378d1`: 0 issues.
- `gen-command-census -check`, `go test ./scripts/cipolicy/ ./test/docsync`,
  the storeclass generator in check mode and the resource census test:
  clean.
- `go test` over every package except `cmd/gc` and
  `internal/worker/workertest`: 230 packages ok, 1 red.
  - `internal/dispatch`
    `TestProcessRalphControlInfraRetryBudgetExhaustionBurns`: the host's.
    Run alone it fails at bare upstream and passed on this tree; the fork
    has no diff in the package. The last ledger recorded it the same way.
- `go test ./cmd/gc`, the whole package (36 minutes): ok, no red test. The
  reverse-migration, default-branch and checkout-root reds of the last
  ledger did not recur.
- During the replay, two reds in `internal/runtime/k8s` and
  `internal/runtime/exec` were the emptied `/tmp/gc-test-gittemplate-*`
  directory (the gc-5unw5t fault, open fork PR #278); both packages passed
  once the directory was removed.
- Trim verification, each on its own tree before the squash: gc-d43dp4
  (`internal/beads/...` and `internal/api/...`), gc-cvl9w
  (`internal/beads/...`, `internal/convoy/...` and a `cmd/gc` convoy and
  capability selection): all pass. The BUILD sync ran 131 BUILD-, shard-
  and manifest-reading tests in `scripts`: all pass.
- Not run: `internal/worker/workertest`, the integration and acceptance
  tiers as suites, and anything under bazel (nogo, the `BUILD files in
  sync` gate, the split-strict lane). Fork CI on the pushed branch is the
  first bazel evidence for this tree.

## Not carried, on purpose

- **#278** (gc-5unw5t), **#276** (gc-xwzbnd): open; apply to the new
  upstream with no conflict.
- **#277** (gc-on1kh2): open; its only conflict is `cmd/gc/BUILD.bazel`. It
  edits `cmd_bd.go`, which gc-x647oo also edits.
- **#275** (gc-pn2gms, draft): needs rework. Conflicts in
  `work_ladder_lane.go` with `1b34e3381` #9327; upstream's `ladderNudgeText`
  never sends the configured nudge and the PR's named-seat arm does, which
  is a behavior ruling. Upstream #9622 (open) covers routed work only.
- **#273** (gc-wprmai): needs rework. `7f092064e` #9623 fixed the snapshot
  lock, so its hunks in `storage_snapshot_files.go` and
  `storage_snapshot_restore.go` drop; the controller, supervisor, Dolt
  lifecycle, ACP and SQLite reservation locks are unfixed upstream.
- **#272** (gc-sa7ogr, draft): needs rework; 21 conflicting files. It
  builds on gc-emhlct, which is tmux-only now, and uses SESSION-START-031
  and 032.
- **#268** (gc-7jt7fb, draft): needs rework; 12 conflicting files. It
  builds on gc-9hy4l, and `e0d802076` #9321 narrowed the drain-ack prune it
  deletes. It needs the OpenAPI spec, clients and dashboard bundle
  regenerated.
- **Open upstream pull requests on the ground of a carry**, none in this
  upstream: #6410 (the wider form of gc-7kea9, dropped), #7901 (gc-l2c6v),
  #7921 (gc-8o8un), #8794 (#243), #6232 (gc-zppbzq), #9338 and #9834
  (gc-7s8mo), #9461 and #9952 (the order sweep call sites), #9069 and #8800
  (gc-dqn8l), #9311 (the `notify-claims-stall.sh` line of gc-d760o), #6373
  (gc-ciew5u), #6334 and its successor #9438 (gc-3znzo8), #9227 (gc-datp57).
  Each becomes a drop or a rework when it merges. beads PR #8535 is the fix
  #245 carried.

## Operational notes for the cutover build

- **bd 1.4.0 is required, and the stores need a one-way migration.** With
  bd 1.3.4 the new gc refuses `gc init` and `gc start`, the supervisor parks
  the city, and doctor reports `bd-version-range`; the escape hatch is
  `GC_BD_VERSION_GUARD=warn` in the supervisor's environment. With bd 1.4.0
  installed gc does not migrate the existing stores (`crossSeriesRefusal`
  refuses a main cursor below 74). Back up first with bd 1.3.4 or a cold
  copy (bd 1.4 refuses `bd export` and `bd backup` on an unmigrated store),
  then run `gc bd --city /Users/gc/Code/loomington migrate schema` and the
  same with `--rig <name>` for each rig. The old gc cannot open a migrated
  store natively. Never export `BD_ALLOW_MIGRATE` or
  `BD_ALLOW_REMOTE_MIGRATE` where gc runs.
- **The town build**: `build-pins.env` moves to beads v1.4.0.
  `build-optimized.sh` applies every `third_party/patches/beads_*.patch` to
  the raw tag and aborts on a failure; upstream's `beads_migrations.patch`
  and new `beads_pure.patch` target gazelle BUILD files and do not apply to
  the v1.4.0 tree, so the script must apply source patches only. The fork
  carries no beads patch any more.
- **Shed behavior**: filtered native listings aggregate side tables again
  (#245); `gc bd show` on a bd fallback omits cross-store edges; the
  `hold-label-routed-to` doctor check is back and `gc ready
  --until-unblocked` is gone; `gc order sweep-tracking` has no
  `--ignore-run-timeouts`; `gc convoy list` is slow again on many convoys;
  the census-owner-liveness check may go yellow on the gascity rig; the
  `dispatch_orders` trace record loses its per-arm timing and gate counts.
- **Managed Dolt** gains `secure_file_priv` and fails closed on a group- or
  other-writable ancestor (`435f35374` #9945). The city's ancestors are
  0755, 0750 and 0700; not exercised.
- **Recovery nudges** no longer send the configured `nudge` text
  (`1b34e3381` #9327).
- **`[beads.resilience]`** is on by default; `control.stalled` can carry a
  non-terminal `error_class: "pending"`.
- **New doctor checks**: `scale-check-work-query-correspondence`,
  `bd-version-range`, `unreachable-routed-work`.
- **Fork CI**: `k8s-kind-smoke.yml` runs its `route` job on `ubuntu-latest`
  on the fork.
- **Build**: Go 1.27.4, unchanged.

## For the next sync

- Check a shed candidate's premise against its callers before it is offered:
  the audit sized gc-cvl9w's "convoy-list half" at 1,250 lines, and 900 of
  them sat on `MembersIn`, which eleven other callers use.
- When the audits finish before the replay, ask for the rulings then and
  take whole-commit sheds out of the todo: this run shed gc-uyshxy (138
  files, three conflicts) and three others without replaying them.
- `make bazel-sync` has a fourth python step, `tools/bazel/darwin_check.py`,
  which needs `bazel query`; the kept checker emulates it.
- A commit body line that begins with `#` is stripped by a later rebase;
  the message brief now forbids it.
- A carry that sends a new beads request member (#244's `ExcludeStatus`)
  inherits that member's server capability gate.
