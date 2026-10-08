# Upstream sync 2026-12-29: carried-commit ledger

Rebase of the fork's carried commits from upstream base `a389789c5`
(2026-12-27, upstream #10304) onto `upstream/main` `afadc0cd4` (2026-12-29,
upstream #8542). 64 upstream commits came in (705 files, +74.8k/-2.6k
lines). The old fork tip was `b144e85f4`: 98 commits over the old base, of
which 94 were carried commits (the 94 of the last sync; no fork pull request
merged in between) and four were the storeclass baseline, the resource
census, the BUILD sync and the ledger.

The operator's instruction for this sync was the standing one: carry less.
Each carried commit was evaluated against the whole of the new upstream by
three independent audits, plus an upstream briefing and an
open-pull-request audit. No consolidation map was made: the 94 commits are
the consolidated set of two days earlier. The operator then ruled on the
two open questions. The result on branch `sync/upstream-2026-12-29` is 92
carried commits, three regenerated artifacts (storeclass baseline, resource
census, Bazel BUILD sync) and this ledger: 96 over `upstream/main`. The
carry against upstream fell from 39,764 added lines to 39,356 (ledgers
excluded); it changes 635 files, as before.

Of the 94: two were dropped because upstream now refuses the paths they
patch, one was trimmed, and none was shed or folded. Of the 92 that remain,
seven changed in this sync and 85 replayed unchanged apart from context.

The largest fact of this sync is not in the carry: upstream moved the
linked beads library and the pinned bd from v1.4.2 to v1.5.0-rc.2, and
refuses bd's store-selecting flags on `gc bd`. Both change what the city
sees on the cutover build; read "Operational notes for the cutover build"
before deploying.

Commits are cited by bead id and fork pull-request number, not by SHA: the
fork's SHAs are rewritten on every sync. Upstream commits are cited by SHA
and pull-request number. Verdict key as in the earlier ledgers: **KEEP**,
**DROP-ABSORBED**, **DROP-SUPERSEDED**, **DROP-OBSOLETE**, **REWORK**,
**REGENERATE**, **SQUASH**, and **SHED** (not covered upstream, dropped
because it is not load-bearing in this city, with the residual risk
recorded).

## What changed upstream (the parts that touched the carry)

- **beads and bd v1.5.0-rc.2** (`859c8fc4e` #10314, `84b57fa19` #10349,
  `d08c0eae0` #10393): the linked library and the pinned bd moved from
  v1.4.2; the accepted range of an installed bd is now 1.4.0 up to but not
  1.6.0. The schema floor is v75. `ListRequest.Brief`, `SkipCounts` and
  `ExcludeStatus` are unchanged, so gc-due3fr, #243 and #244 work as
  before. The fork carries no beads patch.
- **`gc bd` store flags refused** (`409386182` #10365): `--db`,
  `--database`, `-C`/`--directory`, `--global`, `--scope` and
  `-R`/`--remote` exit 1 on every city, before any guard, the by-id door or
  the read disclosure (`bdOtherServiceRefusal` in
  `cmd/gc/bd_qualified_operand.go`). It made gc-by0xrf and gc-q9p79w
  obsolete and the `-C` branch of gc-on1kh2 dead.
- **`gc bd` argv reading** (`23263be93` #10389, `feb6fe514` #10411,
  `ec9e9184d` #10397): the write guard, the close gate and three flag
  guards read aliases and flags in front of the verb through
  `bdGuardArgv` and `bdCobraVerbIndex`; `Inventory.Resolve` looks the
  command up before cobra's help flag exists. gc-nflgxl still covers the
  nine callers of `bdRelocatedClassVerb` upstream did not, and follows the
  help-flag change.
- **Controller demand reads** (`ef31a6cc5` #10324, `d61513324` #10348,
  `22d8fffff` #10418, `22a70d1d3` #10410, `f5358965e` #10405): live reads
  go through a per-store backoff (`cmd/gc/demand_live_backoff.go`,
  `controllerDemandReads`), and a demand repairs run keeps its good open
  Lists. gc-k0n2xi was re-seated on it.
- **Native and http store reads** (`e7ae3ff4e` #10337, `e06c0d460` #10409,
  `9cfbfed3b` #10419, `c406dbf78` #10406, `a1ee88afd` #10381): a per-store
  `listPlan` pushes `ExcludeStatus` for an http store's full scan only, a
  context-bound read view cancels seven read methods, rows carry
  `DependenciesComplete`, and `NativeDoltStore` gained a guarded
  `UpdateIfAssignment` with new capability anchors. #244 and gc-cvl9w
  follow it.
- **http store open** (`f3294bd53` #10174, `47d3afe20` #10279, `20c6eb34a`
  #10328): `openLibraryExtensionStore` retries a transient refusal;
  gc-dnzugu's signature change sits on it. Inert on a Dolt city.
- **Shared-store guard** (`3dcc14e49` #10293): a new
  `internal/citypresence` package and a `shared-bead-store` doctor check.
- **Orders** (`e3ecd942c` #10267): a reserved dispatch lane for probe
  orders, through the `fireCandidate` and `dispatchWisp` paths gc-7s8mo,
  gc-2st54j, gc-2c1aw and gc-xpnop0 already cover.
- **OpenAPI and dashboard** (`afadc0cd4` #8542, `ca6b7a703` #10170,
  `974c790fd` #10340): the spec changed three times, so gc-7jt7fb's
  generated files were regenerated.
- **Ratchets**: storeclass files, the command census (`next_id` 219), the
  `ci.yml` hash, `max_modules` (737), shard counts (`internal/beads` 14,
  acceptance 19) and the two-wave pin (98) are unchanged. The nightly hash
  moved (upstream's). `GC_NATIVE_DEP_MAX_BINARY_BYTES` rose from
  230,000,000 to 244,000,000 (`859c8fc4e` #10314), which ends the
  no-headroom note of the last ledger. `doctorCityStoreCheckCount` is 28
  (was 26). The resource census grew from 780 to 788 rows. Go 1.27.5, Dolt
  2.6.0 and golangci-lint 2.14.0 are unchanged. No workflow gained or
  changed a `runs-on` line.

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
| 14 | gc-dqn8l (#157) | stop reprinting the always+fresh advisory on every command | unchanged |
| 15 | gc-gf1l6 (#162) | exclude merge-cadence beads from the detached-orphan sweep | unchanged |
| 16 | gc-4q9z5 (#168) | splice city.toml edits instead of re-encoding the file | unchanged |
| 17 | gc-ygqk7 (#171) | treat agent idle_timeout=0 as disabled in duration-range | unchanged |
| 18 | gc-9hy4l | gate worktree pruning on live-session liveness | unchanged |
| 19 | gc-f3k8d (#183) | let a queued session nudge carry a bead reference | unchanged |
| 20 | gc-d760o | keep pipefail from reading a grep -q match as absent in two scripts | unchanged |
| 21 | gc-c9upz (#164) | reinstall golangci-lint when the installed one is not the pin | unchanged |
| 22 | gc-cvl9w (#187) | add native ChildrenOfAny and batch convoy member resolution | the SQLite capability list keeps upstream's `AssignmentGuardedUpdaterHandle` (#10381) beside `ChildrenOfAny`; `CachingStore.GetExactBatch` clears upstream's new `DependenciesComplete` mark (#10406) on backing rows, as upstream's `Get` does |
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
| 34 | gc-k0n2xi (#223) | stop re-reading closed session history on every demand pass | reworked: the closed-named index cache wraps the pass's demand reads (`withClosedNamedCache`) instead of embedding the legacy reads, so upstream's live-read backoff (#10324, #10418) still applies |
| 35 | gc-ewcrp6 (#212) | run pre-commit's lint and codegen steps without bazel | unchanged |
| 36 | gc-d43dp4 (#231) | read bead graph children through ChildrenOfAny | unchanged |
| 37 | #237 | read darwin zombie state from kinfo_proc, not a forked ps | unchanged |
| 38 | gc-5pexef (#235) | keep the env slots of BEADS_ and BD_ keys a native Dolt open clears | unchanged |
| 39 | gc-nh4eqz (#234) | run fork CI on GitHub-hosted runners, sized for lanes that execute there | unchanged |
| 40 | gc-due3fr (#219) | scope control-dispatcher wakes, read the ready set as core rows | unchanged |
| 41 | gc-x647oo (#236) | route gc bd read verbs on the deployment layer | unchanged |
| 42 | gc-dnzugu (#239) | control dispatchers take the native store | `openLibraryExtensionStore` keeps the fork's signature and takes upstream's `openLibraryExtensionNative` body and note (#10328) |
| 43 | gc-163b32 (#242) | refuse to fork when supervisor.toml requires a service manager | unchanged |
| 44 | #243 | native listings skip the count aggregates Bead never carries | unchanged |
| 45 | gc-2c1aw (#202) | create a dispatched order root carrying its order-run label | unchanged |
| 46 | gc-oh4e2p (#232) | key the transcript ambiguity check on work_dir | unchanged |
| 47 | gc-2ddu7 (#195) | keep a starting session out of another session's checkout | unchanged |
| 48 | gc-ysf8tb (#215) | find a keyed Claude transcript filed outside the work_dir folder | unchanged |
| 49 | #244 | native listings leave closed rows out through ExcludeStatus | reworked: the exclusion is applied per store, to local stores only (`excludeLeftOutStatuses`); see the note below the table |
| 50 | gc-ciew5u (#249) | start no run tailer on a run cancel | unchanged |
| 51 | gc-7b6msw (#247) | keep every connection a burst returns | unchanged |
| 52 | gc-6dntzs (#251) | add the repository architecture document | unchanged |
| 53 | gc-buhh8z (#255) | tell agents how mail wakes its reader | unchanged |
| 54 | gc-3znzo8 (#253) | never pour bead by bead after a batch error | unchanged |
| 55 | gc-7ezmz5 (#263) | free the not-ready budget test from host speed | unchanged |
| 56 | gc-1kmlit (#260) | stop the bd-child kill tests racing bd's start | unchanged |
| 57 | gc-9calqy (#261) | probe the bead store only where bd serves it | unchanged |
| 58 | gc-emhlct (#256) | put role prompts in Claude's system prompt and quiet caller wakes | unchanged |
| 59 | gc-44dop8 (#262) | stop a start-lock test racing its lock holder | unchanged |
| 60 | gc-5jv1o3 (#267) | free the slow-setup test from host load | unchanged |
| 61 | gc-ifbqzk (#257) | send a reply's notice to the session it reached | unchanged |
| 62 | gc-wj4c7b (#266) | shorten live pump test socket paths on macOS | unchanged |
| 63 | gc-s1p4dv (#264) | keep screen test sockets off TMPDIR | unchanged |
| 64 | gc-datp57 (#270) | free default-branch probe tests from load | unchanged |
| 65 | gc-6c9x1r (#305) | reserve the CPUs the Go format check uses | unchanged |
| 66 | gc-ol92gk (#288) | free lsof probe tests from host load | unchanged |
| 67 | gc-5unw5t (#278) | restore the git template's deleted entries | unchanged |
| 68 | gc-2ipyrh (#291) | keep the pane of an agent that exits at once | unchanged |
| 69 | gc-65uh4x (#292) | free graph workflow tests from host load | unchanged |
| 70 | gc-wprmai (#273) | free a released file lock even mid-fork | unchanged |
| 71 | gc-yxupon (#289) | free the custom-types heal test from load | unchanged |
| 72 | gc-c7knco (#304) | reserve the CPUs the property sims use | unchanged |
| 73 | gc-xwzbnd (#276) | free the ralph infra-retry tests from load | unchanged |
| 74 | gc-fxw3ug (#285) | clear inherited BD_* variables in test setup | unchanged |
| 75 | gc-cz1hec (#284) | find a long-path controller socket on macOS | unchanged |
| 76 | gc-xpnop0 (#280) | tell a live order run from one that has ended | unchanged |
| 77 | gc-iil2hu (#306) | hold every ordinary file lock as a File | unchanged |
| 78 | gc-b110xy (#296) | accept owner-only DACLs for SDDL-aliased SIDs | unchanged |
| 79 | gc-44q3x1 (#287) | free the dolt identity retry test from load | unchanged |
| 80 | gc-on1kh2 (#277) | name the store gc routes a bead id to | trimmed: see Trimmed |
| 81 | gc-bs82ij (#294) | keep a store open's env out of the tmux server | unchanged |
| 82 | gc-1yxhxr (#293) | ignore bash's setpgid race line on macOS | unchanged |
| 83 | gc-3zov2j (#279) | keep every value of a repeated --status or --id | unchanged |
| 84 | gc-0403iv (#309) | retry a graph apply after a write conflict | unchanged |
| 85 | gc-7jt7fb (#268) | let an agent choose to prune its worker_dir | dashboard bundle rebuilt over upstream's (#8542); spec, clients and schema docs regenerate with no diff |
| 86 | gc-nflgxl (#315) | read flags given before the verb as bd does | reworked: `-h`/`--help` in front of the verb goes to bd's own lookup (#10397); two tests dropped; see the note below the table |
| 87 | gc-rj5nn1 (#312) | keep cmd/gc's large test actions inside a 16 GB host | unchanged |
| 88 | gc-tca7z2 (#316) | correct a waiver test's gh module claim | unchanged |
| 89 | gc-5c0na6 (#311) | nudge a session once for each bead handed to it | unchanged |
| 90 | gc-ph5ddl (#313) | read the exit status of a pane tmux did not reap | unchanged |
| 91 | gc-tigoiu (#319) | keep nested work when gc removes a worktree | unchanged |
| 92 | gc-s2tt15 (#320) | skip converged-stamped roots at startup | unchanged |

**#244.** The carry set `ExcludeStatus` in the stateless
`nativeListRequestFromListQuery`, so every plan on every store carried it.
Upstream's `TestActiveScanPlan` now pins that member empty for five plans,
and on an http store whose server refuses the member upstream latches its
own exclusion off, which the carry would have re-added on every listing.
The exclusion is now a per-store step, `NativeDoltStore.excludeLeftOutStatuses`,
called in `list` after `listPlan` and applied to local stores only; `List`,
`ListFullScan` and the context-bound `List` all pass through it. A
library-extension store keeps upstream's behavior whole.
`nativeListExcludedStatuses` is unchanged. The two plan-level tests moved to
that method, with a case that a library-extension plan carries no exclusion,
and `TestNativeDoltStoreListSendsItsPlan` applies it to the plan it expects.

**gc-nflgxl (#315).** `bdCommandWordAt` stepped over `-h`/`--help` as a
root bool; since #10397 bd's lookup runs before the help flag exists, so
`--help list` runs the root's help. Such a token now sends the argv to
`bdCommandWordByLookup`. `"--help list"` moved from
`TestBdCommandWordAtAgreesWithBdsLookup` to the unplaced rows of
`TestBdRelocatedClassVerbPlacesTheVerbAsBdDoes`. Dropped:
`TestBdRootFlagManifestsMatchThePinnedInventories` (upstream's
`TestBdGlobalFlagTablesMatchEveryPinnedRoot` checks the same tables) and
`TestBdArgsFlagValueReadsAFlagBeforeTheVerb` with the `bdArgsFlagValue`
hunk, which belonged to gc-by0xrf. One upstream test changed:
`TestGcBdFlagGuardsForwardWhatTheyAccept` (#10411) expected `-a cairn/
ready` forwarded verbatim, which held upstream only because its walker did
not place the verb. The fork places it, so gc appends the two ready
exclusions as it does for `ready -a cairn/`; the test accepts that exact
argv for the `ready` row and nothing else.

## Dropped because upstream covers it

| Carried commit | Verdict | Upstream | Evidence |
|---|---|---|---|
| gc-by0xrf (#283) name the store `--db` selects in the read disclosure | DROP-OBSOLETE | `409386182` #10365 | `doBd` calls `bdOtherServiceRefusal` (`cmd/gc/cmd_bd.go`) before the disclosure, so an argv carrying `--db` or `--database` never reaches the label the commit corrected |
| gc-q9p79w (#310) route gc bd by every `-C` spelling bd reads | DROP-SUPERSEDED | `409386182` #10365 | upstream refuses every `-C`/`--directory` spelling instead of routing by it |

Both were put to the operator with the alternative of carrying a new
exemption for `--db` and `-C` on single-store cities, and the operator took
upstream's rule (2026-12-29). The cost is outside this repository: see the
first operational note.

## Shed on the operator's ruling (2026-12-29)

None. One candidate was offered and kept: fork PR #243 (native listings
skip the count aggregates). beads 1.5 answers counts for searches of 200
rows or fewer ids-first, which removes most of the cost it avoided;
listings over 200 rows, the cache scan among them, still pay the three
aggregates without it. Not offered again, because they were offered and
kept on 2026-12-27 and the facts did not change: gc-tca7z2 (#316),
gc-1yxhxr (#293), gc-b110xy (#296), gc-ph5ddl (#313), gc-iil2hu (#306).
gc-3zov2j (#279) stays under the standing ruling to wait for beads PR 8477,
which is still open.

## Trimmed

| Carried commit | Removed | Kept |
|---|---|---|
| gc-on1kh2 (#277) | DROP-OBSOLETE: the `-C` branch of `gc bd where <id>`: `bdWhereNamesDirectory`, its call in `bdWhereArgs`, one case of `TestGcBdWhereNamesTheStoreAnExplicitScopeChooses`, six rows of `TestBdWhereArgsRemovesTheIDAlone` and the help text in `cmd_bd.go` and `docs/reference/cli.md`. Upstream refuses `-C` before `bdWhereArgs` runs (#10365) | `gc bd where [--json] <id>`, routed by the id's prefix or an explicit `--rig` or `--city`; `gctk` calls it |

## Consolidated (SQUASH and moves)

None. Replay and review fixups were autosquashed into their owners. The
BUILD-file policy hunks stay with their owners as on 2026-12-27: the
`cpu:8` tags (gc-6c9x1r, gc-c7knco), the memory booking and the patch
export (gc-rj5nn1).

## Regenerated artifacts

- **Command census**: upstream minted no id in range (`next_id` 219) and
  the fork mints none: the ledger and its mirrors equal upstream's
  (`gen-command-census -check` clean).
- **Storeclass baseline**: upstream's files did not change. The same four
  `cmd/gc` ceiling rows as on 2026-12-27, upstream to this tree: cap-assert
  98 to 100, raw-field 177 to 181, raw-param 1073 to 1090, raw-result 268
  to 280. No sealed-package row. `go test ./analyzers/storeclass/...`
  passes.
- **Resource census**: the same rows as on 2026-12-27: new row
  `internal/pidutil/vanish_darwin_test.go` (subprocess 1); changed rows
  `cmd/gc/beads_provider_lifecycle_test.go` (fixed_sleep 4 to 3, subprocess
  51 to 50) and `internal/api/handler_status_scoped_store_test.go`
  (fixed_sleep 5 to 4, subprocess 4 to 3). No count grows.
- **cipolicy**: `expectedCIExecutionHash` is unchanged
  (`f6a4922d24ec05fa3b961c4fa927aa537ee6bfabd511f3442b9f0ad0918f727a`):
  upstream did not touch `ci.yml`. The nightly hash is upstream's.
- **Requirement ids**: upstream's newest are still SESSION-START-030 and
  SESSION-WORK-005. gc-2ddu7 holds 031, gc-emhlct 032 to 034 and gc-7jt7fb
  SESSION-WORK-006. Open fork PR #322 adds SESSION-WORK-007 and #321
  SESSION-ID-017 (upstream ends at 016).
- **Shared counters**: `doctorCityStoreCheckCount` 28, upstream's, against
  28 registered names; the doctor names golden is upstream's 130 lines plus
  `prompt-session-values`. The tmux test manifest has 1,144 rows and all
  293 split-strict known-failure names exist. Root `AGENTS.md` is 19,974
  bytes of the 20,000 budget. `go.mod` and `go.sum` equal upstream's.
- **Generated API and docs**: for gc-7jt7fb, `genschema`, `genspec`,
  `gen-client.sh` (oapi-codegen) and `openapi-ts` leave no diff over the
  merged files; the dashboard bundle was rebuilt with npm on node 26.13.1,
  where Bazel pins another major (typecheck and 944 Vitest tests pass).
  The dashboard now lives under `internal/api/dashboardspa/web`.
- **Bazel BUILD files**: hand-synced (no bazel on the rebase host), 33
  files, with the gazelle-emulating checker at 0 findings on pure upstream
  and on this tree (85 before the commit): 63 `srcs` entries added and 13
  removed, BUILD files for `internal/tomledit` and
  `internal/worktree/removalboundary`, six root filegroup labels from
  `repo_tree.py` (289 to 291 packages), three `tools/darwincheck` labels
  (emulated). The per-file numstat equals the 2026-12-27 commit's: the two
  dropped commits added or removed no Go file. Shard counts are upstream's.
  73 BUILD-, shard- and lane-reading tests in `scripts` pass, and
  `TestBazelGCTestSrcsIncludeEveryUntaggedTestFile` passes. gazelle's exact
  formatting, nogo, sandbox `data` inputs and `MODULE.bazel.lock` stay
  unverified until CI runs.

## Review outcome

One independent reviewer read the rebased tree against the old carried
commits and against upstream without the replay's reasoning, by range-diff
and by reading both sides of each changed commit. No must-fix. Confirmed by
reading both sides: the re-expressions of gc-k0n2xi, #244, gc-cvl9w,
gc-dnzugu and gc-nflgxl; nothing type-asserts the wrapped demand reads; the
trim of gc-on1kh2 is coherent alone; no symbol of a dropped commit survives
and no shipped asset calls `gc bd` with a refused flag; every counter and
id above.

Fixed after the review: the edit to upstream's
`TestGcBdFlagGuardsForwardWhatTheyAccept` accepted any `--exclude-` suffix
on all three read-only rows; it now accepts only the `ready` row with the
exact two exclusions.

Open notes, not changed:

- The fork's `CachingStore.GetExactBatch`, `ChildrenOfAny` and the
  `FieldsCore` live list read the backing store directly, so upstream's new
  context-bound view (#10419) does not cancel them. Upstream's own Live
  path does the same.
- Native `ChildrenOfAny` leaves out a child whose metadata does not parse;
  upstream #10363 added an answer-must-be-complete rule for `BdStore`
  reads. The carry did not change here.
- Two verb finders coexist in `cmd/gc`: the fork's `bdCommandWordAt` and
  upstream's `bdCobraVerbIndex`. They agree on the argvs traced; nothing
  pins that. Folding the fork's onto upstream's was not done: upstream's
  does not check that bd accepts the argv, and the relocated-class read
  guard relies on "unplaced means judge every token".
- `bd_command_word_test.go` still has `-C` and `--db` rows. They call the
  parsers directly and pass, but `gc bd` refuses those argvs first.
- The v2 demand repairs step builds the closed-named index uncached, as it
  did before this sync (gc-k0n2xi covers the desired-state build and the
  external-reads lane).
- The 2026-12-27 ledger lists gc-by0xrf and gc-q9p79w as carried; this
  ledger records their drop.

## Gate results

Go-native, on the rebase host (macOS, no bazel, a live city running), as
one detached niced job on the consolidated tree with the BUILD sync in. The
final tip differs from the gated tree by one assertion in
`cmd/gc/bd_flag_guards_dobd_test.go` (the review's tightening, run
afterwards), commit messages and this ledger.

- golangci-lint 2.14.0 over the 66 packages whose Go files the fork
  changes: clean.
- `go build ./...`, `go vet ./...`, `GOOS=windows go build ./...` and
  `go vet -tags integration ./cmd/gc ./internal/... ./test/...`: clean.
- Every package except `cmd/gc` and `internal/worker/workertest`: 234 pass,
  no red.
- The whole of `cmd/gc` (39 minutes): passes, no red.
- On the final tree: `go test ./cmd/gc -run TestGcBdFlagGuards` (the
  tightened assertion), `gen-command-census -check`, the storeclass
  generator without `-write`, `go test ./scripts/cipolicy ./test/docsync
  ./internal/testpolicy/...`: clean.
- The one red of the replay, before the gate: upstream's
  `TestGcBdFlagGuardsForwardWhatTheyAccept` failed on `-a cairn/ ready`,
  because gc-nflgxl places the verb behind a flag and so appends the ready
  exclusions upstream's finder does not. The test accepts that forwarded
  argv; see gc-nflgxl.

Not run, because it needs bazel or Linux:

- `bazel test //...`: target loading, nogo (the storeclass lint included),
  gazelle's formatting of the hand-synced BUILD files, sandbox `data`
  inputs, shard timings, `MODULE.bazel.lock`.
- The acceptance and integration tiers, and every Linux-only test.
- **Binary size cap.** Upstream raised
  `GC_NATIVE_DEP_MAX_BINARY_BYTES` from 230,000,000 to 244,000,000 in this
  range for the beads v1.5 link. The fork's carry was 0.42 MB two days ago
  and shrank; it was not measured again.

## Not carried, on purpose

- **Open fork pull requests** (three, on 2026-12-29):
  - #323 (draft, gc-2a9zzf): carries beads PR 8535 as a patch against
    v1.4.2. CLOSE-SUPPLANTED: beads v1.5.0-rc.2, which this upstream
    links, contains that merge. Its body says the patch does not apply to
    rc.2 and would stop the beads fetch; not re-tested.
  - #322 (gc-11ajr3): no hunk overlaps upstream. It is built on gc-7jt7fb
    and gc-tigoiu, both of which replayed unchanged in source, so it should
    rebase with no conflict. It adds SESSION-WORK-007, free upstream.
  - #321 (gc-9wmo0e): applies to the new upstream with no conflict; no
    upstream commit in range touches its nine files. It adds SESSION-ID-017.
  - All three heads had red CI checks on the old base; not investigated.
- **`origin/upstream-pr/9088c1b2fd`**: gc-ph5ddl (#313) re-cut for upstream.
  It still merges into the new upstream with no conflict; no upstream pull
  request was opened from it. The operator parked upstream offers on
  2026-12-27.
- **Open upstream pull requests on the ground of a carry**: all 31 the last
  ledger lists are still open, none merged. New: #10422, open on the
  `gc bd` files gc-nflgxl touches. beads PR 8535 is merged and in
  v1.5.0-rc.2; beads PR 8477 (gc-3zov2j) is open.

## Operational notes for the cutover build

Read from upstream's code unless marked; nothing here was exercised on a
running city.

- **gc-toolkit must stop passing `--db` and `-C` to `gc bd` before this
  binary is deployed.** `gc bd` exits 1 with "refused: --db selects another
  bd store or workspace" for `--db`, `--database`, `-C`/`--directory`,
  `--global`, `--scope` and `-R`/`--remote` in every spelling
  (`409386182` #10365); the replacement is `gc bd --rig <rig>` or
  `--city`. In the live pack on 2026-12-29: the `gctk` client prepends
  `bd --db <path>` to every pinned call
  (`services/gctk/internal/gcbd/gcbd.go`, `Client.command`), and about 99
  lines pass `--db` or `-C` to `gc bd`, among them the doctor checks
  `check-wisp-cascade-intact`, `check-closed-implies-landed` and
  `check-root-advancing`, `learning-recurrence.sh`,
  `mol-feedback-distiller.toml`, the mechanik prompt and the
  `raw-bd-invocation` lint rule, whose fix text recommends `--db`. A synced
  `gc` with that pack fails every pinned `gctk` read. Also refused
  everywhere: `gc bd connect`, `disconnect` and `remote`, and a `//NAME/ID`
  operand.
- **The native store is off until each database is migrated to schema
  v75.** The linked beads refuses a main schema cursor below 75 whatever
  `allow_schema_behind_migrate` says, and a bd 1.4.x store sits at v74. gc
  then serves the store through bd (the fallback is from upstream's commit
  message and changelog; the live cursors were not read). Until the
  migration the native-path carries do nothing: gc-cvl9w, gc-d43dp4,
  gc-due3fr, gc-x647oo, gc-dnzugu, #243, #244 and gc-7b6msw. `gc start`,
  `gc reload` and `gc doctor --check bd-schema` print one notice per
  store naming the pinned bd's `bd migrate schema` (`ec109714a` #10295).
- **The migration is the operator's, needs bd 1.5 and is one-way.** bd 1.5
  on a v74 store refuses writes until the migration is consented to, so
  installing bd 1.5 and migrating are one step. Afterwards bd 1.4.x
  refuses the store unless `BD_IGNORE_SCHEMA_SKEW=1`. Migrate only after
  this binary is deployed: the previous fork build would see v75 as ahead
  and block its own native store (inferred from the ahead case), and a
  rollback of gc loses the native store again. Migrations 0075 and 0032 add
  no table or column, only an `is_blocked` recompute. The installed bd
  1.4.2 is inside the accepted range (1.4.0 up to but not 1.6.0), so the
  city starts before any of this. The town `build-pins.env` beads pin moves
  to v1.5.0-rc.2.
- **A second city on a copy of the live store is refused for up to ten
  minutes** (`3dcc14e49` #10293). A controller writes one `agent` bead
  labelled `gc:city-presence` per store, rewritten every two minutes with a
  ten-minute expiry; identity is in `.gc/city-id`. The live city alone and a
  test city on a fresh store cannot trip it. An APFS clone of the live
  store carries the live record: set `GC_SHARED_STORE_GUARD=warn` in the
  test city's environment or wait out the expiry.
- **No fleet restart is expected.** The new session env pins
  (`BD_NO_PERSONAL_REMOTES=1`, an empty `BD_REMOTE`; `a9792b600` #10294,
  `0536f9ae4` #10335) are outside the fingerprint allow-list, and
  `fingerprint.go`, `internal/hooks` and the provider overlays are
  untouched in range.
- **bd inventory re-judged once** (`45e79a083` #10369): the first `gc bd`
  call that needs the inventory walks bd's `--help` tree in a sandbox under
  `.gc/cache/tmp` and caches the verdict in `.gc/cache/bd-inventory.json`.
  It refuses nothing on a non-split city.
- **Claims** (`5114bd52e` #10303, `d485bc27a` #10319): a claim that fails
  for any reason but the bead's own state is settled by reading the bead
  back; `gc hook --claim` exits 1 without claiming other work when it
  cannot read it.
- **Orders**: the bundled health orders that declare `reserved_dispatch`
  dispatch in their own lane, up to three more per tick than
  `max_dispatches_per_tick` (`e3ecd942c` #10267).
- **New doctor checks**: `shared-bead-store`, `work-store-full-scan` and
  `v2-demand-ready`. New controller log lines: a warning after three
  consecutive failed live Ready reads of a store, and one line per backoff
  wait (`f5358965e` #10405, `ef31a6cc5` #10324).
- **Codex nudges**: a queued nudge starved on a busy session waits for
  quiescence instead of being typed into the running turn
  (`83c0cdb5a` #10380). A drained fresh-mode session is not restarted onto
  a deleted anchor (`2a9739d0c` #9621).
- **Service PATH** (changelog note of `9fc3f079e` #10322): the supervisor's
  service `PATH` puts `~/.local/bin` and `~/bin` first and orders run the
  first `gc` found there; confirm no stale `gc` sits beside `bd`.
- **From the carry**: `gc bd where <id>` no longer takes a `-C` directory,
  and the read disclosure no longer names a `--db` store; both argvs are
  refused upstream.

## For the next sync

- A sync two days after the last one still took rulings: read the briefing
  for behavior changes before judging the size by the commit count.
- With no fork pull request merged since the last sync, the consolidation
  map is skipped and the trailing artifacts come out equal to the last
  sync's; say so in their messages.
- A carry that widens what gc reads from an argv (gc-nflgxl) can turn an
  upstream test red that passed only because upstream did not read it. Fix
  the one row with the exact expected argv, not the assertion.
- When gc-toolkit has moved off `--db` and `-C`, the `-C` and `--db` rows
  in `bd_command_word_test.go` can go.
- When the stores are at v75, re-measure #243: beads 1.5's ids-first
  counts may have made it droppable.
