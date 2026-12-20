# Core pack housekeeping orders

Deterministic housekeeping for a Gas City, shipped as part of the bundled
core pack. Every order here is **mechanical** — timer comparisons,
dependency lookups, event decoding — so the controller runs them directly
via `exec` instead of spending agent context. No LLM judgment, no wisps,
no agent pipeline.

Cities that include the core pack get every order below automatically;
none requires per-city configuration.

## Orders

| Order | Trigger | What it does |
| ----- | ------- | ------------ |
| `gate-sweep` | cooldown 30s | Evaluate and close pending gates (timer, GitHub) in the city store and every non-suspended rig store |
| `orphan-sweep` | cooldown 5m | Reset beads assigned to dead agents back to the work pool |
| `cross-rig-deps` | cooldown 5m | Convert satisfied cross-rig `blocks` deps to `related` |
| `convoy-autoclose-backstop` | cooldown 1h | Close open, un-owned convoys whose members are all terminal (reconciles a missed autoclose), and the unit convoys of closed drains |
| `order-tracking-sweep` | cooldown | Close stale order-tracking beads and prune expired tracking history |
| `spawn-storm-detect` | cooldown | Detect beads repeatedly bouncing back to pool |
| `prune-branches` | cooldown | Clean stale `gc/*` branches from all rigs |
| `binding-snapshot` | cooldown 6h | Snapshot a split city's infrastructure binding (`gc storage snapshot --binding --keep 4` into the pack state dir); does nothing on a city with no binding |
| **`nudge-on-route`** | **event `bead.created,bead.updated`** | **Nudge a session once when a bead is handed to it** |
| **`cascade-nudge-on-blocker-close`** | **event `bead.closed`** | **Nudge dependents' assignees or routed targets when a blocker bead closes** |
| **`notify-on-human-gate-creation`** | **event `bead.created`** | **Mail + nudge the addressee when a human gate bead is created** |
| **`renudge-stale-human-gates`** | **cooldown 5m** | **Re-mail + re-nudge the addressee of a human gate left open past a staleness threshold** |
| **`notify-on-claims-stalled`** | **event `agent.claims_stalled`** | **Mail the escalation recipient when an agent's seats stop claiming their work (once per stall episode)** |
| **`notify-on-claims-resumed`** | **event `agent.claims_resumed`** | **Resolve that incident and mail a short note when the agent claims its work again** |

The **event-driven nudge orders** are documented in detail below.

## `nudge-on-route`

**Why.** `gc sling` does not nudge warm-idle workers (issue #1129, closed by
design: cities that reuse warm workers were told to *"introduce orders that
trigger on new beads being created and manually nudge the workers in the warm
set"*). A session reads its hook only in a turn, so an idle session does not
learn of a bead handed to it until something gives it one. This order tells
the session once for each hand-off.

**What a hand-off is.** A bead's `assignee` or `metadata.gc.routed_to` comes to
name a target it named neither of before, whoever wrote it. The order wakes on
`bead.created` and `bead.updated` (`on = "bead.created,bead.updated"`), so a
bead created already handed over counts too. Its script reads `bead.created`,
`bead.updated`, `bead.closed` and `bead.deleted` events oldest first, in either
payload shape (`payload.bead` from the API, a flat `payload` from the local
fallback), and keeps the assignee and route each open bead last showed. An
event that leaves both as they were nudges nobody: a refresh, the holder's
claim, an edit, a close. A bead handed to A, then to B, then back to A draws a
nudge each time. Nothing about the bead's readiness or the target's other work
is read, so a bead handed over before it can be worked still draws its one
nudge.

A write made outside gc, such as a bare `bd update --assignee`, emits no event
as it lands. It reaches the event log when the controller's bead cache sees
the row change, as a `bead.updated` whose actor is `cache-reconcile`; the
comment on `beadEventHookNames` in `cmd/gc/hooks.go` says when that is.

**Who is nudged.** Only a session: the target must be the id, name or alias of
a session `gc session list` reports.

- A route to a pool names the pool, which no session is called, so it nudges
  none of the pool's members. The pool starts or frees a member for the bead
  itself. A bead assigned to one member nudges that member.
- A session with no provider, such as a control dispatcher, takes no prompt
  and is not nudged. Neither is a target that is no session, such as a person
  or a session not created yet.
- A target that wrote one of the bead's events showing itself as the holder,
  such as its own claim, already knows and is not nudged.

**Delivery.** Each run nudges each target once, naming every bead handed to it
since the previous run:
`gc session nudge <target> "<beads> handed to you: <message>" --delivery queue`.
Queue delivery never waits on a turn. An idle session gets the nudge at once
and a busy one at its next boundary. A session that is not running gets it
when it next starts, if the nudge queue still holds it.

**State.** Both files live in `$GC_PACK_STATE_DIR`, which resolves per city
and pack, so multi-city installs never cross-pollinate:

- `nudge-on-route-seq` holds the highest event seq read (one integer). Each
  run reads only the events above it.
- `nudge-on-route-state.json` holds `beads`, the assignee and route of each
  open handed-over bead, and `pending`, the hand-offs not nudged yet.

A run saves its hand-offs as pending before it moves the mark, and saves again
after each target's nudge, so a run killed at the order's timeout loses
nothing. A nudge that fails, or a run whose `gc session list` fails, leaves
the hand-offs pending for the next run, until the bead is handed elsewhere or
closes. A bead leaves `beads` when it closes, is deleted or holds no target,
or once it has shown no event for the retention window. A state that is
missing (the first run, or a lost file) treats each handed-over bead its read
shows as a new hand-off.

**Reads.** The controller fires this order on its own cadence, with no promise
about the gap between fires. Each run with a mark reads the fast window. City
event seqs are contiguous, so when that read's lowest seq is above the mark
plus one, events were missed and the run re-reads the catch-up window. That is
also the first run's read. If even the catch-up read starts above the mark,
or the event seq went backwards (a log reset), the run declares a `partial`
outcome, which the controller records as `order.skipped`, and carries on. A
failed `gc events` read leaves the mark untouched.

**Configuration** (all optional, via `[order.env]` or the controller env):

| Variable | Default | Meaning |
| -------- | ------- | ------- |
| `GC_NUDGE_ON_ROUTE_LOOKBACK` | `2m` | Fast window, read on every run with a mark |
| `GC_NUDGE_ON_ROUTE_MAX_LOOKBACK` | `1h` | Catch-up window: first run, after a gap, after a log reset. `GC_NUDGE_ON_ROUTE_WINDOW` is its earlier name |
| `GC_NUDGE_ON_ROUTE_RETENTION` | `720h` | How long a handed-over bead with no event stays in the state (Ns/Nm/Nh); at least the catch-up window |
| `GC_NUDGE_ON_ROUTE_MESSAGE` | `check for assigned work` | The nudge's text after the list of beads |

## `cascade-nudge-on-blocker-close`

**Why.** When a blocker bead closes (linked via `gc bd dep <dependent> --blocks
<blocker>`), the assignee of each dependent has no event-driven signal that
work can resume — they poll, get nudged by hand, or miss the unblock. This
order removes that class of "the blocker closed but my agent didn't notice"
bug, and is especially useful for human → agent handoff where a human files a
blocker and an agent owns the dependent.

**Event contract.** Triggers on `bead.closed`. This is the event the close
transition actually emits — a closed bead only emits `bead.updated` on a later
metadata edit — so the order fires on the transition that unblocks dependents.
Delivery is at least once: one close can reach the bus twice (from the closing
process and from the controller's cache), which the per-pair dedup below
absorbs. For each closed bead it resolves dependents via:

```
gc bd dep list <blocker> --direction=up --type=blocks --json
```

and nudges every dependent whose status is `open` or `deferred` — at its
`assignee` when one holds the bead:

```
gc session nudge <assignee> "blocker <blocker> closed — your dependent <dep> may be unblocked"
```

An unassigned dependent carrying `metadata.gc.routed_to` — the graph.v2
claim shape, where the assignee stays empty until a session claims the step
— is nudged at that target instead:

```
gc session nudge <member> "blocker <blocker> closed — routed dependent <dep> may be ready to claim"
```

`routed_to` may be a pool base: sling collapses a multi-session slot to the
pool base (`NormalizePoolRouteTarget`), which is the members' `template`,
not a name `gc session nudge` can resolve. The order enumerates the pool's
active members via `gc session list --template <routed_to>` and nudges each,
falling back to a direct `gc session nudge <routed_to>` when the target has
no members (a single-session agent or an explicit slot). A dependent with
both an assignee and a route is nudged at its assignee only: a claimed bead
belongs to its session.

Either way, it skips a dependent that a `blocks` blocker still holds as gc's
readiness rule judges it
(`gc bd dep list <dep> --direction=down --type=blocks --json`): a blocker
other than the one that closed whose status is not `closed`, or any blocker,
the closing one included, that closed blocked (`gc.work_outcome=blocked`),
unless it is a formula step (`gc.step_ref` set) whose `gc.outcome` is
`pass`. Its assignee or routed target has nothing to do yet, and a nudge to
an asleep seat parked on the dependent would wake that seat for nothing; the
seat wakes on its own once the dependent is ready. A `pinned` blocker holds
too, whether the read reports it `pinned` (the bd passthrough) or `open` (the
in-process class-binding read, which folds it). bd's own readiness counts it
satisfied, so a dependent only a pinned blocker holds is not nudged, but a
seat parked on it still wakes: the park reads the store's ready query. gc
itself never pins a bead.
A pair the closing blocker's own blocked close holds is not recorded, whether
or not another blocker holds the dependent too, so that blocker's later close
that passes still nudges. A pair only another blocker holds is recorded like
a nudged one, so later runs in the lookback do not read its blockers again;
the close of the dependent's last blocker is a pair of its own, and nudges. A
row the read cannot judge (an external row, for a blocker outside the
dependent's store, or a row with no status) holds nothing, and a blocker read
that fails proves nothing: the nudge goes out.

**Cross-rig.** A `prefix -> rig` lookup built from `gc rig list` scopes the
dependency lookup and the assignee nudge to the rig that owns each bead, so
cross-rig blocker chains within a city resolve correctly. The routed nudge
runs in default scope: `gc.routed_to` is city-qualified and may name a rig
other than the dependent bead's. Cross-city cascade is out of scope.

**Idempotence.** A `(blocker, dependent)` pair is nudged at most once.

**Dedup state.**
`$GC_PACK_STATE_DIR/cascade-nudge-on-blocker-close-state.json` — a JSON object
mapping `"<blocker>|<dependent>"` to an ISO timestamp, city- and pack-scoped.
Entries older than the retention window are pruned on each run.

**Configuration** (all optional):

| Variable | Default | Meaning |
| -------- | ------- | ------- |
| `GC_CASCADE_NUDGE_LOOKBACK` | `5m` | Event lookback window |
| `GC_CASCADE_NUDGE_RETENTION` | `1h` | Dedup-entry retention (Ns/Nm/Nh) |

## `notify-on-claims-stalled` and `notify-on-claims-resumed`

**Why.** The controller's claims-stall guard notices when an agent
template's seats stop claiming the routed work they were spawned for: a
provider out of usage, an expired account, a CLI that never reads its prompt.
It holds the template's spawns back and records `agent.claims_stalled`; a seat
that claims again records `agent.claims_resumed`. Events alone reach only the
event log. On 2026-10-31 a review lane stood dead for ten hours while ~1,400
seats came and went, and nobody was told.

**Event contract.** Both orders run `assets/scripts/notify-claims-stall.sh`,
which reads both event types over a lookback window and mails through
`escalate.sh` to `$GC_ESCALATION_RECIPIENT` (default `human`):

- a stall mails once per episode: the incident key and fingerprint are the
  episode the guard names, so its probe alerts are not mailed again
  (`escalate.sh` reminds once a day while the stall stands);
- a resumption resolves that incident and mails one short note; an episode
  that is already over is reported by its resumption alone.

**Loud-fail.** An undeliverable mail exits non-zero, so the controller logs
the order's output. It is sent again by the next run that still finds the
event inside the lookback: the next matching event (a probe alert, the
resumption) runs the order. An event read that fails, or `gc events` output
that does not decode, also exits non-zero and mails nothing; a window with no
event is a clean run.

**Overrides.** An `escalate.sh` override written before incident keys, which
rejects `--incident-key` as a usage error, still alerts: the script sends
each alert again without the incident flags, so such a city is mailed on
every run that finds the event instead of once per episode, and the order's
output names the override.

**Configuration** (all optional):

| Variable | Default | Meaning |
| -------- | ------- | ------- |
| `GC_NOTIFY_CLAIMS_STALL_LOOKBACK` | `15m` | Event lookback window |
| `GC_ESCALATION_RECIPIENT` | `human` | Who is mailed |

## Dependencies

Both nudge scripts use only `gc`, `bd`, and `jq` — already required by the
other core-pack scripts. `gc bd` routes the request, then delegates to the
underlying `bd` binary. `jq` is a hard dependency and the scripts fail loud
at startup if it is missing.
