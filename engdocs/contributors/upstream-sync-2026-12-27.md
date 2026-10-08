# Upstream sync 2026-12-27: carried-commit ledger

Rebase of the fork's carried commits from upstream base `77bf378d1`
(2026-12-11, upstream #9979) onto `upstream/main` `a389789c5` (2026-12-27,
upstream #10304). 118 upstream commits came in (799 files, +77.5k/-5.2k
lines). The old fork tip was `6ac79778b`: 116 commits over the old base, of
which 112 were carried commits (the 65 of the last sync and 47 fork pull
requests merged since) and four were the storeclass baseline, the resource
census, the BUILD sync and the ledger.

The operator's instruction for this sync was the standing one: carry less.
Drop whatever upstream covers, shed what this city does not use, and fold a
commit that fixes or extends another carried commit into it. Each carried
commit was evaluated against the whole of the new upstream by five
independent audits (one of them for the session start and prompt cluster),
plus a consolidation map, an upstream briefing and an open-pull-request
audit. The operator then ruled on every shed candidate. The result on branch
`sync/upstream-2026-12-27` is 94 carried commits, three regenerated
artifacts (storeclass baseline, resource census, Bazel BUILD sync) and this
ledger: 98 over `upstream/main`. The carry against upstream fell from 41,450
added lines to 39,764 (ledgers excluded), and from 657 changed files to 635.
The count fell more than the size because most of this sync's reduction is
folding: the 47 new pull requests held many follow-ups to one another.

Of the 112: three were dropped because upstream covers them, one docs-only
commit was dropped under the standing records policy, three were shed whole,
eleven were folded into the commit they extend, and two were trimmed. Of the
94 that remain, 27 changed in this sync and 67 replayed unchanged apart from
context.

Commits are cited by bead id and fork pull-request number, not by SHA: the
fork's SHAs are rewritten on every sync. Upstream commits are cited by SHA
and pull-request number. Verdict key as in the earlier ledgers: **KEEP**,
**DROP-ABSORBED**, **DROP-SUPERSEDED**, **DROP-OBSOLETE**, **REWORK**,
**REGENERATE**, **SQUASH**, and **SHED** (not covered upstream, dropped
because it is not load-bearing in this city, with the residual risk
recorded).

## What changed upstream (the parts that touched the carry)

- **Permission settings and the launch command** (`74e1dec6a` #10230, 103
  files; `50f82a266` #9797; `6f13e552e` #6040): provider commands are
  composed only through the `launch_command.go` builders or `ApplyOptions`,
  the worker handle's start path gained a `StartRefusal` block, and
  `prepareRow` split into `prepareRow` / `rowOptionSources` /
  `prepareRowWith`. Upstream also minted SESSION-START-029 and 030. gc-2ddu7
  and gc-emhlct were re-seated on all of it and renumbered.
- **Molecule creation** (`ad3968e91` #10275, `380949c49` #10176):
  `Instantiate` is a switch with a new `internal/molecule/graph_apply.go`; a
  store that cannot batch is poured one bead at a time with rollback, and a
  rolled-back graph create is retried three times inside `BdStore`. gc-3znzo8
  and gc-0403iv were re-landed on that shape.
- **Control dispatcher** (`288739ac7` #10062, `9129f068b` #3894,
  `a2b77221d` #9760): `dispatch_control_ready.go` was rewritten, the 5,000-row
  scan cut is pinned by a test, a deep-idle backoff added
  `controlWorkflowInProgress`, and the dispatcher's start command changed.
  gc-due3fr and gc-dnzugu follow it.
- **Cached readiness** (`19f1b519e` #10209, `7d8f39810` #10160):
  `MemStore.List` and `readyLocked` changed under gc-due3fr's projection.
- **Config composition memo** (`fa7b16091` #10257, `4b41b389d` #4495): a new
  test reads the memo field gc-x647oo renames, and the registry rig-binding
  scan composes without a pass.
- **Hang budgets in tests** (`6b5253013` #10061, `46b083bd5` #9992): 95
  waits in 35 `cmd/gc` test files moved to `hangBudget`, `awaitClose` and
  `awaitCond`. It absorbed half of gc-4ni0pn and reshaped gc-8o8un.
- **Order dispatch** (`4138e38e1` #10040): exec failures are recorded on
  tracking beads; gc-xpnop0's liveness bookkeeping sits on the new
  `dispatchOne`.
- **Hook claim** (`fc8d43e33` #8833): the hook result schema was rewritten
  for explicit workflow-root continuation. gc-ycww6 would have needed a
  rework and was shed.
- **ACP waits** (`a51cfea89` #9990): a new `lockLifecycleBounded` that
  gc-wprmai retypes.
- **Pre-commit hook** (`70e9d041e` #10054): stages the pack-schema files.
- **CI** (`c7fa90fab` #10077, `b4082b5f3` #10246, `74eee153d` #7839): the
  nightly coverage job moved to an 8-vCPU runner with a test that pins the
  label; `ci.yml` is unchanged, the nightly hash moved with #10225.
- **Dependency and image bumps** (`d6876ef45` #10018, `1d9df765e` #10121,
  `f07b9739b` #10015): absorbed three fork commits.
- **Beads Cloud / http store cluster** (#10171, #10172, #10173, #10278,
  #10281, #10283, #10287, #10288, #10291): inert on a Dolt city; it touched
  `internal/beads/factory.go` under gc-dnzugu.
- **Pins**: beads and bd v1.4.0 to v1.4.2 (`536cae358` #10225; 1.4.0 stays
  supported, no schema change), Go 1.27.4 to 1.27.5, x/net v0.64.0. Dolt
  2.6.0, golangci-lint 2.14.0 and Node 24.22.3 unchanged.
- **Ratchets**: storeclass `cmd/gc` raw-param ceiling 1076 to 1073;
  `internal/beads` shard count 16 to 14, acceptance 18 to 19, the
  integration two-wave pin 97 to 98; every resource-census row re-dated to
  2027-02-28 (#10076); a new source scan,
  `TestBazelGCTestSrcsIncludeEveryUntaggedTestFile`, turns a missing
  `cmd/gc` test `srcs` entry into a Go test failure.

## Carried commits

In replay order. "unchanged" means the patch replayed with no change beyond
context; "new" marks a fork pull request merged since the last sync.

| # | Bead / PR | Purpose | Status this sync |
|---|---|---|---|
| 1 | gc-119r | exclude slash-bearing strings from session bead ID heuristic | unchanged |
| 2 | gc-4kq5vc | pass SSH_AUTH_SOCK through to agent sessions | unchanged |
| 3 | gc-t4pi | skip embedded-Dolt tests on a bd built without CGO | unchanged |
| 4 | gc-beez (#104) | keep staged Codex hooks in the managed form | holds gc-yiety5 (#295): the tmux start re-normalizes staged Codex hooks; see Consolidated |
| 5 | gc-wq7t4 (#111) | synchronize activity-window tests on output, not the wall clock | unchanged |
| 6 | gc-zppbzq (#250) | expand city-level rig-scoped orders per rig | unchanged |
| 7 | gc-8o8un (#118) | stop the reload accept-refresh test deadlocking the binary | reworked: on upstream's hang-budget waits (#10061); `recvReloadRequest` and the handler exit are bounded by `hangBudget` |
| 8 | gc-l2c6v (#122) | close the tickDebouncer cancelPending race with an in-flight fire | unchanged |
| 9 | gc-rfxju | reject nameless pool routes instead of stamping unclaimable steps | unchanged |
| 10 | gc-5fdrr (#144) | release a closed legacy holder's name to its configured identity | unchanged |
| 11 | gc-i52hj (#147) | defer the compact integrity gate on same-count hash drift | unchanged |
| 12 | gc-6a6vz (#155) | make a bounded order-history read store-complete | unchanged |
| 13 | gc-8jrtx (#156) | make load-sensitive push-gate test deadlines deterministic | unchanged |
| 14 | gc-dqn8l (#157) | stop reprinting the always+fresh advisory on every command | unchanged |
| 15 | gc-gf1l6 (#162) | exclude merge-cadence beads from the detached-orphan sweep | unchanged |
| 16 | gc-4q9z5 (#168) | splice city.toml edits instead of re-encoding the file | unchanged |
| 17 | gc-ygqk7 (#171) | treat agent idle_timeout=0 as disabled in duration-range | unchanged |
| 18 | gc-9hy4l | gate worktree pruning on live-session liveness | unchanged |
| 19 | gc-f3k8d (#183) | let a queued session nudge carry a bead reference | unchanged |
| 20 | gc-d760o | keep pipefail from reading a grep -q match as absent in two scripts | unchanged |
| 21 | gc-c9upz (#164) | reinstall golangci-lint when the installed one is not the pin | unchanged |
| 22 | gc-cvl9w (#187) | add native ChildrenOfAny and batch convoy member resolution | unchanged |
| 23 | gc-ymv5j4 (#208) | list only open members in the open-work guard and sidecar close | unchanged |
| 24 | gc-7s8mo (#209) | keep an in-flight run's tracking bead until its timeout passes | unchanged |
| 25 | gc-0mue2i (#210) | converge closed workflow roots that list no steps | unchanged |
| 26 | gc-2st54j (#204) | share each store's in-flight gate index read across the pass | unchanged |
| 27 | gc-stxs1f (#198) | isolate HOME in the legacy structured-transcript downgrade test | unchanged |
| 28 | gc-8g3jj (#192) | fail a backup sync that exits 0 without committing its manifest | unchanged |
| 29 | gc-92bf3j (#205) | pin GOTMPDIR to cmd/gc's per-run test temp root | unchanged |
| 30 | gc-dd0bdr (#221) | keep the caller's city path out of message assertions | unchanged |
| 31 | gc-dz7j6r (#203) | set the fixture's group in TestStatOwnerReportsRealOwnership | unchanged |
| 32 | gc-1ghh2b (#220) | keep fixture HOMEs off Homebrew's network on macOS | unchanged |
| 33 | gc-vf5swy (#201) | run test-local-parallel jobs in a non-login shell | unchanged |
| 34 | gc-k0n2xi (#223) | stop re-reading closed session history on every demand pass | one new upstream test call (`refused_start_test.go`, #10230) takes `, nil` |
| 35 | gc-ewcrp6 (#212) | run pre-commit's lint and codegen steps without bazel | the hook stages upstream's pack-schema files (#10054) and keeps `CGO_ENABLED=0` codegen; its fixture creates both files |
| 36 | gc-d43dp4 (#231) | read bead graph children through ChildrenOfAny | unchanged |
| 37 | #237 | read darwin zombie state from kinfo_proc, not a forked ps | unchanged |
| 38 | gc-5pexef (#235) | keep the env slots of BEADS_ and BD_ keys a native Dolt open clears | unchanged |
| 39 | gc-nh4eqz (#234) | run fork CI on GitHub-hosted runners, sized for lanes that execute there | holds gc-96cx5n (#302), gc-5uqtvs (#301), gc-837u2c (#303), gc-nzc54z (#297) and gc-e8che5 (#314); the coverage job keeps upstream's 8-vCPU label (#10077) inside the owner guard; see Consolidated |
| 40 | gc-due3fr (#219) | scope control-dispatcher wakes, read the ready set as core rows | trimmed: see Trimmed; re-landed on upstream's rewritten `dispatch_control_ready.go` and `memstore.go` |
| 41 | gc-x647oo (#236) | route gc bd read verbs on the deployment layer | reworked: `memo.composed` in upstream's new `config_short_commands_test.go` (#10257); the trims table follows #4495's registry scan; two cache tests give their city an initialized store (#10051) |
| 42 | gc-dnzugu (#239) | control dispatchers take the native store | reworked: `factory.go` keeps #10278's marker and interface; upstream's new `controlWorkflowInProgress` (#3894) closes with `closeControlStoreHandle` |
| 43 | gc-163b32 (#242) | refuse to fork when supervisor.toml requires a service manager | unchanged |
| 44 | #243 | native listings skip the count aggregates Bead never carries | unchanged |
| 45 | gc-2c1aw (#202) | create a dispatched order root carrying its order-run label | `RootLabels` lands in upstream's new `graph_apply.go` as well |
| 46 | gc-oh4e2p (#232) | key the transcript ambiguity check on work_dir | unchanged |
| 47 | gc-2ddu7 (#195) | keep a starting session out of another session's checkout | reworked: on upstream's `prepareRow` / `rowOptionSources` / `prepareRowWith` split (#10230); requirement row is SESSION-START-031 |
| 48 | gc-ysf8tb (#215) | find a keyed Claude transcript filed outside the work_dir folder | unchanged |
| 49 | #244 | native listings leave closed rows out through ExcludeStatus | unchanged |
| 50 | gc-ciew5u (#249) | start no run tailer on a run cancel | unchanged |
| 51 | gc-7b6msw (#247) | keep every connection a burst returns | unchanged |
| 52 | gc-6dntzs (#251) | add the repository architecture document | unchanged |
| 53 | gc-buhh8z (#255) | tell agents how mail wakes its reader | unchanged |
| 54 | gc-3znzo8 (#253) | never pour bead by bead after a batch error | reworked: upstream's `Instantiate` switch (#10275) stands; its default arm returns the retry's error instead of pouring bead by bead |
| 55 | gc-7ezmz5 (#263) | free the not-ready budget test from host speed | unchanged |
| 56 | gc-1kmlit (#260) | stop the bd-child kill tests racing bd's start | unchanged |
| 57 | gc-9calqy (#261) | probe the bead store only where bd serves it | unchanged |
| 58 | gc-emhlct (#256) | put role prompts in Claude's system prompt and quiet caller wakes | holds gc-l4s40z (#281) and gc-sa7ogr (#272); reworked on #10230 and #9797: see the note below the table |
| 59 | gc-44dop8 (#262) | stop a start-lock test racing its lock holder | unchanged |
| 60 | gc-5jv1o3 (#267) | free the slow-setup test from host load | holds gc-gsekun (#300), the Unix-only build of the test |
| 61 | gc-ifbqzk (#257) | send a reply's notice to the session it reached | unchanged |
| 62 | gc-wj4c7b (#266) | shorten live pump test socket paths on macOS | unchanged |
| 63 | gc-s1p4dv (#264) | keep screen test sockets off TMPDIR | unchanged |
| 64 | gc-datp57 (#270) | free default-branch probe tests from load | unchanged |
| 65 | gc-6c9x1r (#305) | reserve the CPUs the Go format check uses | new; unchanged |
| 66 | gc-ol92gk (#288) | free lsof probe tests from host load | new; unchanged |
| 67 | gc-5unw5t (#278) | restore the git template's deleted entries | new; unchanged |
| 68 | gc-2ipyrh (#291) | keep the pane of an agent that exits at once | new; slimmed: see Trimmed |
| 69 | gc-65uh4x (#292) | free graph workflow tests from host load | new; both appended tests kept beside upstream's (#10009) |
| 70 | gc-wprmai (#273) | free a released file lock even mid-fork | new; upstream's `lockLifecycleBounded` (#9990) returns `*filelock.File` |
| 71 | gc-yxupon (#289) | free the custom-types heal test from load | new; unchanged |
| 72 | gc-c7knco (#304) | reserve the CPUs the property sims use | new; unchanged |
| 73 | gc-xwzbnd (#276) | free the ralph infra-retry tests from load | new; unchanged |
| 74 | gc-fxw3ug (#285) | clear inherited BD_* variables in test setup | new; unchanged |
| 75 | gc-cz1hec (#284) | find a long-path controller socket on macOS | new; unchanged |
| 76 | gc-xpnop0 (#280) | tell a live order run from one that has ended | new; holds gc-dx9h8f (#308); `dispatchOne` on upstream's shape (#10040); sits after gc-cz1hec |
| 77 | gc-iil2hu (#306) | hold every ordinary file lock as a File | new; unchanged; offered as a shed and kept |
| 78 | gc-b110xy (#296) | accept owner-only DACLs for SDDL-aliased SIDs | new; unchanged; offered as a shed and kept |
| 79 | gc-44q3x1 (#287) | free the dolt identity retry test from load | new; unchanged |
| 80 | gc-on1kh2 (#277) | name the store gc routes a bead id to | new; unchanged |
| 81 | gc-by0xrf (#283) | name the store --db selects in the read disclosure | new; unchanged |
| 82 | gc-bs82ij (#294) | keep a store open's env out of the tmux server | new; unchanged |
| 83 | gc-1yxhxr (#293) | ignore bash's setpgid race line on macOS | new; unchanged; offered as a shed and kept |
| 84 | gc-q9p79w (#310) | route gc bd by every -C spelling bd reads | new; unchanged |
| 85 | gc-3zov2j (#279) | keep every value of a repeated --status or --id | new; unchanged |
| 86 | gc-0403iv (#309) | retry a graph apply after a write conflict | new; re-landed on upstream's `graph_apply.go`; see Review outcome |
| 87 | gc-7jt7fb (#268) | let an agent choose to prune its worker_dir | new; OpenAPI spec, clients and dashboard bundle regenerated |
| 88 | gc-nflgxl (#315) | read flags given before the verb as bd does | new; unchanged |
| 89 | gc-rj5nn1 (#312) | keep cmd/gc's large test actions inside a 16 GB host | new; holds gc-urmod6 (#317), the Go memory limit patch and the 11 GB booking |
| 90 | gc-tca7z2 (#316) | correct a waiver test's gh module claim | new; re-expressed as an edit of upstream's current comment; offered as a shed and kept |
| 91 | gc-5c0na6 (#311) | nudge a session once for each bead handed to it | new; unchanged |
| 92 | gc-ph5ddl (#313) | read the exit status of a pane tmux did not reap | new; unchanged; offered as a shed and kept |
| 93 | gc-tigoiu (#319) | keep nested work when gc removes a worktree | new; unchanged |
| 94 | gc-s2tt15 (#320) | skip converged-stamped roots at startup | new; unchanged |

**gc-emhlct (#256), with #281 and #272.** The three were squashed on the old
history (#281 and #272 apply on #256 with no conflict) and replayed as one
commit, so upstream's changes were resolved once; 18 files conflicted.
`startDecision` in `internal/worker/handle_lifecycle.go` takes upstream's
body, including the `StartRefusal` block; `restartLaunch` replaces
upstream's `restartCommand`, which had no caller left.
`resolveWorkerLaunchProvider` returns upstream's `session.MissingAgent` and
its caller returns `worker.RefusedRuntime`. `internal/api/session_runtime.go`
carries the fork's hints without `ApplyStartupPrompt`, then upstream's two
`PermissionRestriction` lines. `openWork` moved inside `rowOptionSources`,
so upstream's second caller (`launchWorkOptions`) gets it. The fingerprint
partition's `excludedFromCore` lists the fork's `SystemPrompt`,
`SystemPromptFileFlag` and `BeginsConversation` beside upstream's
`FreshCommand` and `PermissionRestriction`; the fingerprint version stays
upstream's v8. Requirement rows are SESSION-START-032, 033 and 034. The
schema docs and `config.md` were regenerated with `genschema`.

## Dropped because upstream covers it

| Carried commit | Verdict | Upstream | Evidence |
|---|---|---|---|
| gc-33teef (#299) Go 1.27.5 and x/net v0.64.0 | DROP-ABSORBED | `d6876ef45` #10018 | no fork line is left against the new upstream in any of its 20 files |
| gc-rnka00 (#307) k8s image packages and kubectl | DROP-ABSORBED | `1d9df765e` #10121 | the same change; `Dockerfile.base`, `Dockerfile.controller` and the release gate are byte-identical upstream, the waiver entries match, and the remaining delta was comment wording |
| gc-wojgun (#298) image CVEs and the git download | DROP-ABSORBED | `f07b9739b` #10015, `1d9df765e` #10121 | upstream covers the package updates. Not covered: the fork's two lines that moved the git tarball download off `mirrors.edge.kernel.org`; the mirror answered HTTP 200 for the pinned tarball on 2026-12-27 (one HEAD request), so they went too |

Dropped under the standing records policy (docs-only commits are not
carry): gc-4belqf (#282), the paragraph in `engdocs/architecture/event-bus.md`
on the bus's acknowledged append. Upstream has no equivalent text; the page
is upstream's again.

## Shed on the operator's ruling (2026-12-27)

None of these is covered upstream. Each was presented with its evidence and
the operator chose to stop carrying it.

| Carried commit | Why it was not load-bearing here | Residual risk |
|---|---|---|
| gc-ycww6 (#193) `step_reminder` on a held `gc hook --claim` result | gc-toolkit reads the claimed step through `claim-context.sh`, not this field; upstream #8833 rewrote the result schema, so keeping it meant a rework | a consumer that does read the field gets no step on a held claim |
| gc-tu3gos (#286) test ignores go.mod files above the checkout root | the stray go.mod of 2026-11-20 is gone and none sits above `$TMPDIR`, `/private/tmp` or `/private/var/tmp` | the test reds again if one reappears; a hand-run test binary outside a checkout could widen the dolt leak guard's kill scope |
| gc-4ni0pn (#290) order exec env tests freed from load | upstream #10061 rewrote `orderDispatchTestEnv` (that half is DROP-ABSORBED); the rest was a fake lsof in seven tests, and gc-ol92gk already lifts the lsof deadline it worked around | unmeasured: a slow real lsof must fit the 60 s hang budget |

Offered and kept (the operator did not select them): gc-tca7z2 (#316),
gc-1yxhxr (#293), gc-b110xy (#296), gc-ph5ddl (#313), gc-iil2hu (#306), the
`prompt-session-values` doctor check of #272 and the
`system_prompt_file_flag` config key of #256. Not offered again, because
they were offered and kept on 2026-12-11: gc-buhh8z (#255) and gc-9calqy
(#261). Not offered, under the standing ruling to wait for beads PR 8477:
gc-3zov2j (#279). Not offered because other things depend on it: gc-6dntzs
(#251), the architecture document (a docsync exemption, gc-toolkit's
review-arch skill and gc-xpnop0 edit or read it).

## Trimmed

| Carried commit | Removed | Kept |
|---|---|---|
| gc-due3fr (#219) | SHED: its removal of the 5,000-row control-ready scan cut. Upstream's `controlReadyScanLimit`, truncation block and tests are upstream's again (#10062 pins the cut), and the fork's `TestControlReadyScanReadsTheWholeGraphBinding` is gone. Live legs held 16, 112 and 333 ready rows in one read-only sample. Risk: a leg at 5,000 or more ready rows hides some dispatcher beads and logs that it did | the wake scope and the `FieldsCore` projection on the native and caching read path |
| gc-2ipyrh (#291) | SHED to the slim form: the deletion of upstream's `setRemainOnExit` start step and every hunk in `internal/runtime/tmux/startup_test.go` (upstream rewrote two of those tests in #10270). Risk: the slim form is new in this sync; upstream PR 9784 for the full fix is open | the `remainOnExit` flag on session creation with its failure handling, the real-tmux test, and two unit tests in a new `create_remain_on_exit_test.go` |

## Consolidated (SQUASH and moves)

| Into | From | Why |
|---|---|---|
| gc-emhlct (#256) | gc-l4s40z (#281), gc-sa7ogr (#272) | #281 reworks one function #256 introduced; #272 is built on #256 and reworks its prompt file. The operator ruled the fold of #272 |
| gc-nh4eqz (#234) | gc-96cx5n (#302), gc-5uqtvs (#301), gc-837u2c (#303), gc-nzc54z (#297), gc-e8che5 (#314) | all five edit the fork's `bazel.yml` and `review-formulas.yml` lane and runner lines and the test #234 created; their hunks interleave, so a narrower fold (#314 into #302) conflicted across the others |
| gc-beez (#104) | gc-yiety5 (#295) | it calls #104's normalizer from the tmux start |
| gc-5jv1o3 (#267) | gc-gsekun (#300) | it moves the test #267 rewrote into a Unix-only file; #267 alone breaks the Windows build |
| gc-xpnop0 (#280) | gc-dx9h8f (#308) | one hunk in a test file #280 created. #280 moved after gc-cz1hec (#284), whose `pollWithinHangBudget` the folded test calls |
| gc-rj5nn1 (#312) | gc-urmod6 (#317) | it retunes #312's memory booking, which is right only with its rules_go patch |
| BUILD sync commit | plain `srcs` / `deps` hunks of 15 carried commits | BUILD entries are regenerated, one commit. Hand-set policy stays with its owner: the `cpu:8` tags (gc-6c9x1r, gc-c7knco), the memory booking and the patch export (gc-rj5nn1) |
| storeclass commit | baseline and ceiling rows of gc-7jt7fb | regenerated, one commit |

Proposed by the consolidation map and not done: moving the auto-prune half
of gc-9hy4l into gc-7jt7fb, which deletes it (a hunk-level split of about
350 lines), and folding gc-xpnop0 into gc-7s8mo, whose sweep rule it
replaces. Both stay as they are; the messages say what each commit does on
its own.

Replay and review fixups were autosquashed into their owners.

## Regenerated artifacts

- **Command census**: upstream minted no id in range (`next_id` 219) and the
  fork mints none: the ledger and its mirrors equal upstream's
  (`gen-command-census -check` clean).
- **Storeclass baseline**: four `cmd/gc` ceiling rows, upstream to this
  tree: cap-assert 98 to 100, raw-field 177 to 181, raw-param 1073 to 1090,
  raw-result 268 to 280. No sealed-package row, no mint, unwrap, cache-peel
  or read-marker growth. `go test ./analyzers/storeclass/...` passes. The
  generator needs the ICU CGO flags; without them it skips
  `internal/beads` and fails.
- **Resource census**: new row `internal/pidutil/vanish_darwin_test.go`
  (subprocess 1); changed rows `cmd/gc/beads_provider_lifecycle_test.go`
  (fixed_sleep 4 to 3, subprocess 51 to 50) and
  `internal/api/handler_status_scoped_store_test.go` (fixed_sleep 5 to 4,
  subprocess 4 to 3). No count grows.
- **cipolicy**: `expectedCIExecutionHash` is unchanged
  (`f6a4922d24ec05fa3b961c4fa927aa537ee6bfabd511f3442b9f0ad0918f727a`):
  upstream did not touch `ci.yml`. The nightly hash is upstream's.
- **Requirement ids**: upstream's newest is SESSION-START-030. gc-2ddu7
  holds 031 and gc-emhlct 032, 033 and 034. gc-7jt7fb holds SESSION-WORK-006
  (upstream's newest is 005). The 2026-11-22 and 2026-12-11 ledgers cite the
  old numbers.
- **Shared counters**: `doctorCityStoreCheckCount` 26, upstream's; the
  doctor names golden is upstream's 127 lines plus `prompt-session-values`.
  Root `AGENTS.md` is 19,974 bytes of the 20,000 budget with gc-tigoiu's
  row. `go.mod` and `go.sum` equal upstream's.
- **Generated API and docs**: for gc-7jt7fb the OpenAPI spec, the Go client
  (oapi-codegen v2.6.0) and the TS client (openapi-ts 0.97.3) regenerate
  with no diff over the merged files; the dashboard bundle was rebuilt with
  npm on node 26.13.1, where Bazel pins 24.22.3 (typecheck and 944 Vitest
  tests pass). `genschema` and `genspec` leave no diff on the final tree.
- **Bazel BUILD files**: hand-synced (no bazel on the rebase host), 33
  files, with the gazelle-emulating checker at 0 findings on pure upstream
  and on this tree (85 before the commit): 63 `srcs` entries added and 13
  removed, new BUILD files for `internal/tomledit` and
  `internal/worktree/removalboundary`, six root filegroup labels from
  `repo_tree.py`, three `tools/darwincheck` labels (emulated:
  `darwin_check.py` needs `bazel query`). Shard counts are upstream's:
  `internal/beads` 14, acceptance 19, the two-wave pin 98. 171 BUILD-,
  shard- and manifest-reading tests in `scripts` pass, and
  `TestBazelGCTestSrcsIncludeEveryUntaggedTestFile` passes. gazelle's exact
  formatting, nogo, sandbox `data` inputs and `MODULE.bazel.lock` (the fork
  adds a rules_go patch in `MODULE.bazel`) stay unverified until CI runs.

## Review outcome

One independent reviewer read the rebased tree against the old carried
commits and against upstream without the replay's reasoning, by range-diff
and by comparing the fork's net patch per file before and after (71 of 611
fork-touched files differ; each was read). No must-fix. Confirmed by
reading both sides: every re-expression named above; the refused-session
path behaves as upstream's; no provider command line is split and rejoined;
nothing of #281 or #272 was lost in the fold; the filelock refactor missed
no upstream lock site; every Blacksmith label in a pull-request or
push-triggered workflow is guarded except one upstream file (below); all
field sync sites of gc-7jt7fb are wired; no symbol, test or schema entry of
a dropped or shed commit survives; SESSION-START 001 to 034 and
SESSION-WORK 001 to 006 are unique and consecutive; the tmux test
manifest's 1,143 rows match the tests line by line; all 284
split-strict known-failure names exist.

Fixed after the review: a sentence in `engdocs/architecture/dispatch.md`
that still said a ledger is read whole (gc-due3fr). The reviewer also noted
that the replay had moved a gc-x647oo test from a read to a write; the gate
found the cause and the test is a read again (Gate results).

Open notes, not changed:

- gc-0403iv classes a write conflict as retryable in `Instantiate`, and
  upstream #10176 already retries a rolled-back conflict three times inside
  `BdStore`. On the BdStore lane a persistent conflict is therefore tried
  up to six times before it is reported. It is safe and only slower to
  report; the native lane, which this city uses, has no upstream retry.
- `.github/workflows/rbe-worker-env-canary.yml` has a bare Blacksmith label
  and runs on a push to `main` that touches `tools/rbe/worker-env.txt` or
  `platforms/BUILD.bazel`, and every six hours. The file is upstream's and
  the fork never touched it; upstream changed both paths in this range, so
  the cutover push matches it.
- gc-beez's post-start Codex normalization may overlap upstream #9098's own
  convergence of installer-owned hook files; not measured.
- The warm-reuse branches of gc-2ddu7 and gc-emhlct still have no test of
  their own.

## Gate results

Go-native, on the rebase host (macOS, no bazel, a live city running), as
one detached niced job on the consolidated tree with the BUILD sync in. The
final tip differs from the gated tree by one sentence in
`engdocs/architecture/dispatch.md`, the two test files of the fix below,
commit messages and this ledger.

- golangci-lint 2.14.0 over the 66 packages whose Go files the fork changes: clean.
- `go build ./...`, `go vet ./...`, `GOOS=windows go build ./...` and
  `go vet -tags integration ./cmd/gc ./internal/... ./test/...`: clean. Each
  commit that received a fold builds and vets alone.
- Every package except `cmd/gc` and `internal/worker/workertest`: 231 pass,
  one red package. `internal/runtime/exec` failed
  `TestOpsCarrierReadyPromptCRLF` and `TestOpsCarrierIdleReadings`; the
  package passes whole alone at the tip (170 s). **Load.**
- The whole of `cmd/gc` (33 minutes): one red, the carry's, fixed.
  `TestGcBdReadHealsABundledCacheCompositionRejects` (gc-x647oo) failed
  alone at the tip too. Upstream `4b6894a87` #10051 runs the provider health
  check, whose composition the test pins, only for a city that owns an
  initialized bd store, and the test's city had none. The test now writes
  the store's metadata. The replay had already changed
  `TestBdPassthroughConfigNeedsNoFallbackForAnAbsentCache` to drive a write
  for what was the same cause; it is back on a read with the same fixture.
  Both pass with the rest of `TestBdPassthrough|TestGcBd` (157 s). No code
  outside tests changed, and the live city owns an initialized store.
- On the final tree: `gen-command-census -check`, the storeclass generator
  without `-write`, `go test ./scripts/cipolicy ./test/docsync
  ./internal/testpolicy/...`: clean.
- Reds seen during the replay under load of 100 to 210 and green since:
  `internal/runtime/runtimecontract` (timed out whole twice; passes in the
  gate), `internal/session` `TestManagerStartWaitsForTheRuntimeLease`,
  `internal/runtime/tmux` `TestRunSetupCommandCancellationRunsRollbackTrap`,
  `cmd/gc` `TestRigSharedStoreRefusalIsLiftedByTheSameAttestation`.

Not run, because it needs bazel or Linux:

- `bazel test //...`: target loading, nogo (the storeclass lint included),
  gazelle's formatting of the hand-synced BUILD files, sandbox `data`
  inputs, shard timings, `MODULE.bazel.lock`.
- The acceptance and integration tiers, and every Linux-only test.
- **Binary size cap.** `//scripts:check_native_dependency_surface_test`
  caps the hermetic `//cmd/gc` at 230,000,000 bytes. Estimated from stripped
  `linux/amd64` builds against the cap comment's baseline (217,918,032 bytes
  at `3efe0a867`): the old fork tip 227.1 MB, the new upstream alone 229.8
  MB, this tip 230.2 MB. The fork's carry is 0.42 MB of that; upstream used
  the rest of the headroom. The estimate is a proxy and the margin is 0.2
  MB either way. If the test is red on the first CI run, raise
  `GC_NATIVE_DEP_MAX_BINARY_BYTES` in `scripts/BUILD.bazel` in gc-rj5nn1.
  The script's own default cap (190 MB) is exceeded on this host at
  upstream too and gates nothing.

## Not carried, on purpose

- **Open fork pull requests**: none (`gh pr list --state open` returned an
  empty list on 2026-12-27). Every pull request the last ledger listed is
  merged and carried (#268, #272, #273, #276, #277, #278) or closed (#275,
  gc-pn2gms; its branch `origin/polecat/gc-pn2gms` conflicts with the new
  upstream in many files and is retired).
- **`origin/upstream-pr/9088c1b2fd`**: gc-ph5ddl (#313) re-cut for upstream
  as one commit on upstream `148a54b99` (#10159). No upstream pull request
  was opened from it. It merges into the new upstream with no conflict.
  Upstream `0485188d0` (#10270) rewrote tests in the same `startup_test.go`:
  re-read before sending.
- **Open upstream pull requests on the ground of a carry**, none in this
  upstream. Each becomes a drop or a rework when it merges.
  - Still open from the last ledger: #7901 (gc-l2c6v), #7921 (gc-8o8un),
    #8794 (#243), #6232 (gc-zppbzq), #9338 and #9834 (gc-7s8mo), #9461 and
    #9952 (the order sweep call sites), #9069 and #8800 (gc-dqn8l), #9311
    (gc-d760o), #6373 (gc-ciew5u), #6334 and #9438 (gc-3znzo8), #9227
    (gc-datp57). #6410 was closed unmerged on 2026-12-13.
  - New: #9387 (the same fix as gc-s2tt15), #9491 (gc-tigoiu and
    gc-7jt7fb), #10300, #9400, #10000 and #10083 (gc-5c0na6), #9622
    (gc-5c0na6 and the retired #275), #6486 (near gc-xpnop0), #9455 and
    #4996 (the Codex hook normalization in gc-beez), #8878 (near gc-q9p79w,
    gc-3zov2j and gc-nflgxl), #6628 and #6986 (near gc-emhlct), #10226 and
    #9784 (the tmux start path of gc-2ipyrh and gc-ph5ddl), #10073 (the ACP
    orphan test flake; no fork code on its files).
  - beads PR 8535, the fix #245 carried, is merged in beads but is not in
    v1.4.2; nothing is carried for it. beads PR 8477 (gc-3zov2j) is open.

## Operational notes for the cutover build

Read from upstream's code unless marked; nothing here was exercised on a
running city.

- **Validate the config with the new binary before restarting.** Upstream
  #10230 decides permission settings in one place, and a config that now
  fails is refused whole: a running city keeps its old config while `gc`
  commands that read the file fail. Run `gc config show --validate`, and
  `gc config explain` for any agent whose provider is a wrapper command
  (`claude-pick` here). The live config writes no permission setting, so no
  command line is expected to change and no restart is expected from it.
- **Build flag.** Upstream turned Go's Green Tea collector off (`5dcaa373a`
  #10292, `89e19a2ef` #10299): `make build` and the release builds set
  `GOEXPERIMENT=nogreenteagc`. A build path that is not `make build`, such
  as the city's `build-optimized.sh`, must set it too.
- **No fleet restart from the fingerprint bump.** The runtime fingerprint
  moves v7 to v8 (`ec2eaeb40` #9098) and v7 hashes are rebaselined
  silently.
- **Control dispatchers restart once**: their start command changed to
  `{{.GCBin}} convoy control --serve --follow` (`a2b77221d` #9760).
- **Route-away release acts on existing beads at the first reconcile**
  (`532d06be8` #4073): a bead routed to a pool other than the agent of every
  live session that owns its assignee is unassigned 90 s after
  `gc.routed_at`, and a bead routed before the upgrade has no such stamp,
  which reads as already elapsed. Before the cutover, list beads that are
  assigned to a live session and routed to another pool; those hand-offs
  complete on the first pass.
- **Codex fresh wakes launch the bare command** (`6f13e552e` #6040): a
  forced-fresh wake of a provider with no session-id flag no longer carries
  resume syntax. The Codex pools here run `wake_mode = fresh`.
- **bd**: the supported range is unchanged (1.4.0 up to but not 1.5.0); gc
  links the beads 1.4.2 library and the schema is unchanged. The town
  `build-pins.env` beads pin moves to v1.4.2. bd 1.4.1 and later set a Dolt
  root password on each proxied-server workspace they create, which an
  older bd cannot open; existing workspaces are unaffected.
- **New doctor checks**: `provider-args-append` and `skill-missing-sink`.
  The second reports a live session whose own work dir lacks its agent's
  skill sink, which is what a session working in a worktree looks like:
  expect warnings.
- **`gc events` shows more stops**: `session.stopped` is now recorded for
  restart requests and session-bead retirement (`53a7596e6` #10185).
- **Control dispatcher idle backoff** (`9129f068b` #3894): after about 52 s
  quiet the follow loop sleeps 30 s, so a raw `bd` write that publishes no
  event is picked up within 30 s. Control scans now return store errors
  instead of falling back to an external `bd ready` (`288739ac7` #10062).
- **Managed Dolt admission** (`4d9dd14e8` #10148): `gc dolt-state
  start-managed` and `recover-managed` exit 3 for a scope with no
  `city.toml` or with a `.beads/redirect`, and the bd pack script treats
  that as final.
- **`GC_HOME` against the account home** (`e660e7e8e` #10027): the isolated
  override check compares `GC_HOME` with the user database's home, not
  `$HOME`. Per-agent homes on this host change `HOME`; a launcher that
  leaves `GC_HOME` at the account default now resolves the supervisor's
  socket. Not exercised here.
- **Spawn-storm sweep** writes a new sidecar `spawn-storm-state.json`; the
  first sweep seeds it without alerting (`5ff8ab125` #10162).
- **From the carry**: a held `gc hook --claim` result no longer carries
  `step_reminder` (gc-ycww6 shed), and the control-ready scan cuts at 5,000
  rows again, with a log line when it does (gc-due3fr trimmed).
- Not checked: how the binary reconciles the city `pack.toml`'s pinned
  `core` and `bd` imports (`sha:e38ce9cc55`) with its embedded packs.

## For the next sync

- The reduction came from folding, not from upstream: three drops for 118
  upstream commits. Fork pull requests that follow up on one another arrive
  as separate commits; the consolidation map is where the count falls.
- A cluster of commits that edit the same workflow lines folds whole, in
  original order, into the cluster's oldest commit. A narrower fold inside
  it conflicts across the others.
- Squash a fold cluster with heavy upstream conflicts on the old history
  first, and replay it as one commit (gc-emhlct here): the conflicts are
  resolved once.
- Ask the rulings while the first stretch replays. All three whole sheds
  were removed from the todo before they replayed.
- The storeclass generator needs the ICU CGO flags.
- A fork test that goes red because upstream gated the path it drives
  (#10051 here) is fixed at the fixture. Changing what the test drives hid
  the cause for one stretch and lost the assertion.
- The binary size cap has no headroom left; see Gate results.
- Upstream's `TestBazelGCTestSrcsIncludeEveryUntaggedTestFile` fails on the
  consolidated tree until the BUILD sync commit lands; run the full gate
  after it, not before.
- gc-0403iv's conflict retry and upstream #10176's overlap on the BdStore
  lane; when upstream retries on the native lane too, the fork's edit goes.
- `runs-on` lines in upstream workflows the fork never touched are not
  guarded (`rbe-worker-env-canary.yml`). Decide once whether the fork
  guards or disables it.
