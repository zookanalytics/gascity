---
title: "Orders"
---


> Last verified against code: 2026-03-01

## Summary

Orders are Gas City's derived mechanism (Layer 2-4, part of Formulas
& Molecules) for scheduled and event-driven work dispatch without human
intervention. Each order pairs a trigger condition (when to fire) with
an action (a shell script or formula wisp), living as an
`order.toml` file inside formula directories. The controller
evaluates all non-manual triggers on every pass of its orders lane (about
once per patrol interval, off the controller tick) and dispatches due
orders -- exec orders run shell scripts directly with no LLM
involvement, while formula orders instantiate wisps dispatched to
agent pools.

## Key Concepts

- **Order**: A parsed definition from an `order.toml` file with
  a Name (derived from subdirectory name), a dispatch action (Formula or
  Exec, mutually exclusive), a Trigger type, trigger-specific parameters, and
  optional Pool routing. Defined in the `Order` struct at
  `internal/orders/order.go`.

- **Trigger**: The trigger condition that controls when an order fires.
  Five types exist: `cooldown` (minimum interval since last run), `cron`
  (5-field schedule matching), `condition` (shell command exits 0),
  `event` (matching events after a cursor position), and `manual`
  (explicit invocation only, never auto-fires). See
  `internal/orders/triggers.go`.

- **Exec Order**: An order whose action is a shell command
  (`exec` field) run directly by the controller. No LLM, no agent, no
  wisp. The script receives `ORDER_DIR` in its environment, set to
  the directory containing the `order.toml` file. Default timeout:
  60 seconds.

- **Formula Order**: An order whose action is a formula name
  (`formula` field). When the trigger opens, the controller calls `MolCook`
  to instantiate a wisp and labels it for pool dispatch. Default timeout:
  30 seconds.

- **ScopedName**: A rig-qualified key that creates unique identity for
  orders across rigs. City-level orders use the plain name
  (e.g., `dolt-health`). Rig-level orders append `:rig:<rigName>`
  (e.g., `dolt-health:rig:demo-repo`). ScopedName drives independent
  cooldown tracking, event cursors, and label scoping.

- **Formula Layer**: A directory scanned for `orders/*/order.toml`.
  Layers are ordered lowest to highest priority; a higher-priority layer's
  order definition overrides a lower-priority one with the same
  subdirectory name (last-wins semantics).

- **Tracking Bead**: A bead created synchronously before each dispatch
  goroutine launches, labeled `order-run:<scopedName>`. Serves dual
  purpose: prevents the cooldown trigger from re-firing on the next tick,
  and provides execution history for `gc order history`.

## Architecture

The order subsystem spans two packages:

- **`internal/orders/`** -- parsing, validation, scanning, and trigger
  evaluation. Pure library code with no side effects beyond shell command
  execution for condition triggers.
- **`cmd/gc/`** -- controller-side dispatch (`order_dispatch.go`)
  and CLI commands (`cmd_order.go`). Wires the library into the
  controller loop and the `gc order` command tree.

```
                ┌──────────────────────────────────────────────────┐
                │           Orders Lane Pass                       │
                │           cmd/gc/orders_lane.go                  │
                │                                                  │
                │  ┌────────────────────────────────────────────┐  │
                │  │  orderDispatcher.dispatch(ctx, now)    │  │
                │  │  cmd/gc/order_dispatch.go              │  │
                │  │                                             │  │
                │  │  for each order:                       │  │
                │  │    ┌───────────────────────────────────┐    │  │
                │  │    │ CheckTrigger(a, now, lastRunFn,      │    │  │
                │  │    │          ep, cursorFn)             │    │  │
                │  │    │ internal/orders/triggers.go      │    │  │
                │  │    └───────────┬───────────────────────┘    │  │
                │  │                │                             │  │
                │  │        ┌───────▼────────┐                   │  │
                │  │        │ TriggerResult.Due? │                   │  │
                │  │        └──┬──────────┬──┘                   │  │
                │  │       no  │          │ yes                   │  │
                │  │       skip│          ▼                       │  │
                │  │           │  Create tracking bead (sync)    │  │
                │  │           │          │                       │  │
                │  │           │          ▼                       │  │
                │  │           │  go dispatchOne(a) ──────────┐  │  │
                │  │           │     ┌────────┬────────┐      │  │  │
                │  │           │     │ IsExec │Formula │      │  │  │
                │  │           │     ▼        ▼        │      │  │  │
                │  │           │  shell    MolCook     │      │  │  │
                │  │           │  script   + label     │      │  │  │
                │  │           │     │        │        │      │  │  │
                │  │           │     └────┬───┘        │      │  │  │
                │  │           │          ▼            │      │  │  │
                │  │           │   Record event       │      │  │  │
                │  │           │   (fired/completed/  │      │  │  │
                │  │           │    failed)            │      │  │  │
                │  │           │                       │      │  │  │
                │  └───────────┴───────────────────────┴──────┘  │
                └──────────────────────────────────────────────────┘

                ┌──────────────────────────────────────────────────┐
                │          Order Discovery (Startup)          │
                │                                                  │
                │  buildOrderDispatcher()                     │
                │    ├─ cityFormulaLayers(cfg)                     │
                │    ├─ orders.Scan(cityLayers)               │
                │    ├─ for each rig:                              │
                │    │   ├─ rigExclusiveLayers(rigLayers, city)    │
                │    │   ├─ orders.Scan(exclusive)            │
                │    │   └─ stamp Rig field on each order     │
                │    ├─ filter out manual-trigger orders          │
                │    └─ return memoryOrderDispatcher           │
                └──────────────────────────────────────────────────┘
```

### Data Flow

**Discovery (on controller start and config reload):**

1. `buildOrderDispatcher()` resolves city-level formula layers via
   `cityFormulaLayers()` and calls `orders.Scan()` to find city
   orders.
2. For each rig, `rigExclusiveLayers()` strips the city prefix from the
   rig's formula layers to avoid double-scanning city orders. The
   remaining rig-exclusive layers are scanned separately.
3. Rig orders get their `Rig` field stamped with the rig name.
4. Manual-trigger orders are filtered out (they never auto-dispatch).
5. If no auto-dispatchable orders remain, the dispatcher is nil
   (nil-guard pattern -- callers check before use).

**When dispatch runs (the orders lane):**

Order dispatch runs on its own lane (`cmd/gc/orders_lane.go`), off the
controller tick: a due order never waits behind session reconciliation, and
the tick never waits on order gates.

- **Startup.** `run()` dispatches once synchronously before the cold-start
  session reconcile (MAINT-008), then starts the lane, so orders keep
  dispatching while that reconcile runs.
- **Wakes and the duty cycle.** Each controller tick that gets past its
  FS-pressure gate wakes the lane at the point where the tick used to
  dispatch. A wake starts a pass at once if the lane has been idle, since
  its previous pass ended, at least as long as that pass ran. Otherwise the
  wake waits until it has, and every wake in that wait (including one that
  lands mid-pass) joins the single pass that follows. The lane is busy at
  most half the time while a pass fits in the patrol interval (a longer
  pass is followed by one interval idle), never runs two passes back to
  back, and a city with short passes keeps the tick's poke latency.
- **Backstop timer.** One timer, reset at the end of every pass, runs a pass
  one patrol interval after the previous pass ended if nothing else has, so
  a wedged or slow tick does not stop dispatch. A waiting wake never waits
  longer than the backstop. Where a pass outlasts the patrol interval (on
  maintainer-city a pass is ~32s against a 15s interval), the backstop
  always comes first and the lane runs one pass per interval plus pass
  time.
- **A pass** applies the FS-pressure gate (the tick's rule: skip while
  pressure is high, force a pass after `maxConsecutiveFSPressureSkips`; the
  lane counts its own skips, so the tick's forced passes do not reset
  them). Unlike the tick's gate, which a config change bypasses, the
  lane's gate has no config-change bypass: under sustained pressure a
  config change waits for the lane's own forced pass, up to
  `maxConsecutiveFSPressureSkips`+1 passes. After the gate, a pass runs
  the managed-Dolt preflight and the periodic order rescan, installs any
  staged dispatcher (a reload's, or the rescan's), runs the
  tracking/nudge-mail watchdogs, and calls `dispatch()`. The preflight
  waits at most 30 seconds for a Dolt recover, counted from when the
  recover started; past that the pass carries on and the recover keeps
  running, so a slow recover never holds up dispatch. A panic
  is recovered per pass (`safeTick`). Each pass is its own trace cycle
  with trigger `orders`.
- **Reloads never wait on a pass.** A pass holds the lane's `passMu` for the
  live dispatcher, the retired dispatchers and the watchdog clocks. A config
  reload stages the rebuilt dispatcher and installs it at once if the lane
  is idle. Otherwise the next pass installs it, draining the outgoing
  dispatcher first. A pass already in flight when the reload lands
  finishes on the outgoing dispatcher.
- **Generation guard.** A reload that stages a dispatcher bumps an
  order-set generation, after it has published its config. A full reload
  always stages; a same-revision reload stages only when its rescan finds
  the order set changed; a superseded reload never stages. Each pass reads
  the generation and the one config snapshot the whole pass uses (trace,
  rescan, watchdogs) as a pair, under the lock the bump takes, so no stage
  lands between them. The rescan stages its result only if the generation
  is unchanged, so a rescan of pre-reload config can never overwrite the
  reload's dispatcher.
- **Shutdown.** `run()` cancels and joins the lane on every exit, so a
  normal shutdown drains the dispatchers with the lane stopped. A forced
  shutdown can overlap a pass that is still running. Then it logs
  `orders lane still running; skipping order dispatcher drain` and skips
  the drain rather than block on the pass or race it. Tracking beads left
  open are closed by the orphaned-tracking sweep on the next start.
- **Dispatch budget.** `[orders] max_dispatches_per_tick` (default 4) caps
  how many clock-driven orders (cooldown, cron and event triggers) a pass
  dispatches; due condition orders are outside it. The cap is a rate over
  the patrol interval. A pass may dispatch the cap once for each patrol
  interval since the previous pass began, and only the fraction of a
  dispatch carries to the next pass. A pass's length is store latency, the
  maintenance arms and the duty cycle, none of which the cap is about, and a
  cap spent once per pass would let a slow stretch cut the dispatch rate for
  every order at once. A pass the lane skips for FS pressure or a suspended
  city keeps the orders waiting just as a slow pass does, so the accrual
  runs through it. A pass never gets less than the cap, which is what the
  first pass after a start gets. It never gets more than one rotation,
  because it cannot dispatch an order twice, so the burst after a long gap
  is each due order once. When more orders are due than a pass may
  dispatch, the pass serves them in a rotation that resumes after the last
  order it dispatched, so each due order waits at most one rotation: the due
  orders divided by the dispatch rate. A reload or rescan that rebuilds the
  dispatcher resumes the rotation at the same order, found by name, and
  keeps the budget accruing.
- **Visibility.** Each tick that wakes the lane (so not a pressure-skipped
  or canceled tick) records a `wake_orders_lane` operation whose
  `backstop_ran`, `backstop_age_seconds` and `backstop_last_reason` fields
  give the age and trigger of the lane's last pass that reached dispatch.
  Passes the FS gate skips do not count, so an age that keeps growing means
  the lane is stuck or starved by pressure. Each pass's `dispatch_orders`
  operation splits the pass into its arms (`rescan_ms`, `install_ms`,
  `tracking_sweep_ms`, `tracking_retention_ms`, `nudge_mail_sweep_ms`,
  `dispatch_ms`) and records what the dispatch did: its `budget`, the
  orders it `dispatched`, the budgeted orders the rotation left `unreached`,
  and the orders each gate held back (`gated_open_tracking`,
  `gated_open_work`, `gate_failed_closed`, `gate_backoff`). A pass that
  keeps leaving orders unreached is short of budget; a pass whose gates
  hold orders back is waiting on earlier dispatches or on a slow store.

**Trigger evaluation and dispatch (on each lane pass):**

1. `dispatch()` iterates all non-manual orders.
2. `CheckTrigger()` evaluates the trigger condition against current time,
   last-run history (from bead store), and event state (from event bus).
3. For each due order, a tracking bead is created **synchronously**
   with label `order-run:<scopedName>`. This is critical: it
   prevents the cooldown trigger from re-firing on the next pass.
4. A goroutine calls `dispatchOne()` with a context timeout derived from
   `effectiveTimeout()` (per-order timeout capped by global
   `max_timeout`).
5. `dispatchOne()` records an `order.fired` event, then branches:
   - **Exec**: `dispatchExec()` runs the shell command via `ExecRunner`,
     labels the tracking bead with `exec` (or `exec-failed`), and
     records `order.completed` or `order.failed`.
   - **Formula**: `dispatchWisp()` compiles the formula, puts the
     `gc.routed_to` pool route on the recipe's root step, instantiates it
     with `molecule.Instantiate()`, passing the run's labels
     (`order-run:<scopedName>`, and the `order:`/`seq:` event cursor for an
     event trigger) as `molecule.Options.RootLabels`, and records
     `order.completed` or `order.failed`.

**Scanning (`orders.Scan()`):**

1. For each formula layer (ordered lowest to highest priority), read
   `<layer>/orders/*/order.toml`.
2. Parse each TOML file into an `Order` struct. Set `Name` from the
   subdirectory name, `Source` from the absolute file path.
3. Higher-priority layers overwrite lower ones by name (map keyed on
   subdirectory name).
4. Exclude disabled orders (`enabled = false`) and those in the
   `skip` list.
5. Return the result slice preserving discovery order.

### Key Types

- **`Order`** (`internal/orders/order.go`): The parsed
  order definition. Fields: Name, Description, Formula, Exec, Trigger,
  Interval, Schedule, Check, On, Pool, Timeout, Enabled, Source, Rig.

- **`TriggerResult`** (`internal/orders/triggers.go`): The outcome of a
  trigger check. Fields: Due (bool), Reason (human-readable), LastRun
  (time.Time).

- **`orderDispatcher`** (`cmd/gc/order_dispatch.go`): Interface
  with a single method `dispatch(ctx, cityPath, now)`. Production
  implementation is `memoryOrderDispatcher`.

- **`memoryOrderDispatcher`** (`cmd/gc/order_dispatch.go`):
  Holds the scanned order list, bead store, events provider, command
  runner, exec runner, events recorder, stderr writer, and max timeout.

- **`ExecRunner`** (`cmd/gc/order_dispatch.go`): Function type
  `func(ctx, command, dir string, env []string) ([]byte, error)` for
  running shell commands. Production implementation `shellExecRunner`
  uses `os/exec`.

## Invariants

These properties must hold for the order subsystem to be correct.
Violations indicate bugs.

- **Formula XOR Exec**: Every order has exactly one of `formula` or
  `exec` set. `Validate()` rejects orders with both or neither.

- **Exec orders have no pool**: An exec order runs a shell
  script directly on the controller. It has no agent pipeline and
  therefore no pool. `Validate()` rejects `exec` + `pool` combinations.

- **Trigger type requires matching parameters**: A `cooldown` trigger requires
  `interval`, a `cron` trigger requires `schedule`, a `condition` trigger
  requires `check`, an `event` trigger requires `on`. `Validate()` enforces
  these per-trigger-type constraints.

- **Tracking beads are created before dispatch goroutines**: The tracking
  bead (labeled `order-run:<scopedName>`) is created synchronously
  in the main dispatch loop. This prevents the cooldown trigger from
  re-firing on the next lane pass while the dispatch goroutine is
  still running.

- **Automated sweeps keep a tracking bead only while its run is going**:
  The open tracking bead is the order's single-flight gate. Closing it
  under a run that is still going lets the order start a second run
  beside it. Keeping it after its run has ended holds the order shut for
  nothing, which happens when the run's process dies before closing it
  or when the close fails while the bead store is not answering. Two
  signals tell a sweep that a run is still going. The first is the
  dispatcher's in-flight set: the tracking-bead ids whose dispatch
  goroutine is still running in this controller, shared by every
  dispatcher a reload builds or retires. The second is the process an
  exec run's command runs as. The dispatcher and `gc order run` record
  it on the tracking bead once the command starts (`order_run_process`
  metadata: the pid and the host's start identity for it), so a sweep in
  another process, or after a controller restart, can ask the process
  table whether that same process is still running. Each lane pass runs
  a watchdog, at most every 30s, that closes stale open tracking beads
  for every order, so a bead no dispatch closed cannot jam its order. It
  keeps a bead past 2m while the run is in the in-flight set, however
  old it is, because the dispatcher kills the run at the timeout it
  launched it with. It also keeps one while the command the bead records
  is still running, but only until the bead is 2m older than the timeout
  the run was launched with (`order_run_timeout` metadata), because the
  controller that would have killed that run may be gone. Every other
  stale tracking bead belongs to a run that has ended and closes at 2m.
  At startup, before the new controller dispatches anything, the
  orphaned-tracking sweep reads the city store, each rig's store and the
  orders binding, and closes every open tracking bead except those whose
  recorded command is still running inside that same bound.
  `gc order sweep-tracking`, which the core `order-tracking-sweep`
  maintenance order runs every minute, runs in its own process and
  cannot see the in-flight set. It keeps every run with no outcome label
  until the bead is `--stale-after` older than its recorded timeout,
  unless an operator passes `--ignore-run-timeouts`, and the watchdog
  closes the bead of a run that has ended well before that.

- **A dispatched root is created carrying its run evidence**: The
  open-work gate, the cooldown clock's last-run fallback, the stale-wisp
  sweep and `gc order history` find a formula order's run by the
  `order-run:<scopedName>` label on its molecule root. Both writers of
  that root, `dispatchWisp()` and `gc order run`, create it carrying the
  label and the event cursor (`molecule.Options.RootLabels`) and the pool
  route (on the recipe's root step), so the root exists with its evidence
  or not at all. A root labeled by a later write is a running molecule
  those readers cannot attribute to its order, and a non-idempotent order
  fires again over it. The labels never ride the recipe:
  `molecule.Instantiate` refuses a recipe step that carries an
  `order-run:` label, a label only the order's own dispatch writes.

- **ScopedName provides rig isolation**: The same order name
  deployed to multiple rigs produces independent scoped names (e.g.,
  `dolt-health:rig:rig-a` vs `dolt-health:rig:rig-b`). Cooldown
  tracking, event cursors, and history queries all use ScopedName.
  Firing one rig's order does not affect another rig's trigger
  evaluation.

- **Higher-priority layers override lower by name**: When the same
  order subdirectory name exists in multiple formula layers,
  `Scan()` uses the definition from the highest-priority layer (last in
  the layers slice). The override is total (the entire TOML definition
  replaces the lower one).

- **Manual triggers never auto-fire**: `CheckTrigger()` for a `manual` trigger
  always returns `Due: false`. Manual orders are filtered out of the
  dispatcher entirely during build. They can only be triggered via
  `gc order run`.

- **Disabled orders are excluded from scan results**: `Scan()`
  filters out orders with `enabled = false`. They do not appear in
  any CLI command output or dispatch evaluation.

- **Cron trigger fires at most once per minute**: After matching the 5-field
  schedule, `checkCron()` verifies the last run was not in the same
  truncated minute. This prevents duplicate fires within a single cron
  window.

- **Event trigger uses cursor-based deduplication**: Event orders track
  the highest processed event sequence number via `seq:<N>` labels on
  order-run beads. Formula orders stamp the wisp root or failure tracking
  bead; exec orders stamp the tracking bead before the command runs. Subsequent
  trigger checks use `AfterSeq` filtering to avoid reprocessing
  already-handled events. The dispatcher also keeps an in-memory floor per
  event order: the event head it read before a check that matched nothing.
  A check reads past the larger of the run cursor and the floor, so it reads
  only the events recorded since the previous check, and an order whose event
  stays absent never rescans the event history. An order that has never run
  starts at the head read when its dispatcher was built, before the
  controller records `controller.started`, so events recorded between boot
  and its first check still fire it. Floors and starts carry across
  dispatcher rebuilds; a check that cannot read the log is logged and moves
  nothing.

- **Dispatch goroutines are drained on controller exit**: Each due
  order launches a goroutine whose completion is tracked by an
  in-flight counter and channel signal on the dispatcher. Controller
  shutdown and config reload call `orderDispatcher.drain(ctx)` with
  a bounded timeout so tracking bead outcomes and `order.failed` /
  `order.completed` events are persisted before the dispatcher is
  discarded. Reload retains any dispatcher that does not drain before
  its timeout and drains it again during controller shutdown. Failed
  orders emit `order.failed` events but do not retry; the tracking
  bead prevents re-fire within the same cooldown window.

- **No role names in Go code**: The order subsystem operates on
  config-driven pool names and formula references. No line of Go
  references a specific role name.

## Interactions

| Depends on | How |
|---|---|
| `internal/config` | `OrdersConfig` for skip list and max timeout. `FormulaLayers` for formula directory resolution. `City` struct for config access. |
| `internal/events` | `Recorder` for emitting `order.fired`, `order.completed`, `order.failed` events. `Provider` for event trigger queries (`List` with `AfterSeq` filtering). |
| `internal/beads` | `Store` for creating tracking beads, querying last-run history (`ListByLabel`), and instantiating wisps (`MolCook`). `CommandRunner` for bd CLI invocation. |
| `internal/fsys` | `FS` interface for filesystem abstraction in `Scan()` (enables fake filesystem in tests). `OSFS` for production. |

| Depended on by | How |
|---|---|
| `cmd/gc/city_runtime.go` | The controller builds the order dispatcher on startup and config reload and hands it to the orders lane (`cmd/gc/orders_lane.go`), which calls `dispatch()` on each lane pass. Each tick wakes the lane instead of dispatching. |
| `cmd/gc/cmd_order.go` | CLI commands (`gc order list/show/run/check/history`) use `orders.Scan()` and `orders.CheckTrigger()` for user-facing operations. |
| Health Patrol (`cmd/gc/`) | Order dispatch is not a tick phase. The tick wakes the orders lane; the lane dispatches on its own goroutine, paced by its duty cycle and a patrol-interval backstop. |

## Code Map

| File | Responsibility |
|---|---|
| `internal/orders/order.go` | `Order` struct, `Parse()`, `Validate()`, `IsEnabled()`, `IsExec()`, `TimeoutOrDefault()`, `ScopedName()` |
| `internal/orders/triggers.go` | `TriggerResult`, `CheckTrigger()`, `checkCooldown()`, `checkCron()`, `checkCondition()`, `checkEvent()`, `cronFieldMatches()`, `MaxSeqFromLabels()` |
| `internal/orders/scanner.go` | `Scan()` -- discovers orders across formula layers with priority override |
| `cmd/gc/orders_lane.go` | The orders lane: duty-cycle wake pacing and backstop timer, `runOrdersLanePass()`, the FS-pressure gate, dispatcher staging and install, the order-set generation guard |
| `cmd/gc/order_dispatch.go` | `orderDispatcher` interface, `memoryOrderDispatcher`, `buildOrderDispatcher()`, `dispatch()`, `dispatchOne()`, `dispatchExec()`, `dispatchWisp()`, `effectiveTimeout()`, `rigExclusiveLayers()`, `qualifyPool()`, `ExecRunner`, `shellExecRunner` |
| `cmd/gc/order_run_liveness.go` | What tells a sweep a run is still going: `orderRunLiveKeep()`, the stale watchdog's check of the dispatchers' in-flight sets and the recorded command process, `orderRunOutlivedItsControllerAt()`, the boot sweep's check, and `recordOrderRunProcess()` and `orderRunProcessRunning()`, which record that process and check it against the process table |
| `cmd/gc/cmd_order.go` | CLI commands: `gc order list`, `show`, `run`, `check`, `history`. Helper functions: `loadOrders()`, `loadAllOrders()`, `cityFormulaLayers()`, `findOrder()`, `orderLastRunFn()`, `bdCursorFunc()` |

## Configuration

Orders are defined as `order.toml` files inside formula
directories following the structure
`<formulaDir>/orders/<name>/order.toml`. The `[orders]`
section in `city.toml` controls global order behavior.

### order.toml (per-order definition)

```toml
[order]
description = "Check database health"
formula = "mol-db-health"        # dispatch action (XOR with exec)
# exec = "scripts/check-db.sh"   # alternative: shell script dispatch
trigger = "cooldown"                # cooldown | cron | condition | event | manual
interval = "5m"                  # required for cooldown trigger
# schedule = "0 3 * * *"         # required for cron trigger (5-field)
# check = "test -f /tmp/flag"    # required for condition trigger
# on = "bead.closed"             # required for event trigger
pool = "worker"                  # target pool for formula dispatch (optional)
timeout = "90s"                  # per-order timeout (optional)
enabled = true                   # default: true
```

### city.toml (global settings)

```toml
[orders]
skip = ["noisy-order"]      # order names to exclude from scanning
max_timeout = "120s"             # hard cap on per-order timeout (default: uncapped)
```

### Order layering (override priority, lowest to highest)

The formula layer order determines which `order.toml` wins when the
same order name exists in multiple layers:

1. **City pack formulas** -- from pack referenced in `city.toml`
2. **City local formulas** -- from `[formulas]` section or `.gc/formulas/`
3. **Rig pack formulas** -- from pack applied to a specific rig
4. **Rig local formulas** -- from rig's `formulas_dir`

A higher-numbered layer completely replaces a lower-numbered layer's
definition for the same order name. This enables packs to
define defaults that operators override locally.

### Rig-scoped orders

An order is stamped with a rig name from one of two sources:

- **A rig's own layers.** When a rig has rig-exclusive formula layers
  (layers beyond the city prefix) or pack directories of its own, the
  orders found there are stamped with the rig name. An order there that
  declares `scope = "city"` is the exception: it registers once,
  city-wide, with no stamp.
- **A city-level order that declares `scope = "rig"`.** Such an order,
  from a pack the city imports or from the city's own `orders/`, is
  copied once per configured rig, each copy stamped with its rig, and
  never registers city-wide. A rig whose own layers define an order of
  the same name gets no copy, because the higher layer's definition
  decides for that rig, and neither does a rig whose own order scan
  failed and was skipped.

An order that declares nothing registers where it is defined: once,
city-wide, from a city-level layer, and stamped with the rig from a
rig's own layers. The stamp produces independent scoped tracking:

- Same order deployed to rigs `rig-a` and `rig-b` tracks
  independently as `db-health:rig:rig-a` and `db-health:rig:rig-b`.
- Pool names are auto-qualified: `pool = "worker"` in rig `demo-repo`
  becomes `pool:demo-repo/worker` on the wisp label. Already-qualified
  names (containing `/`) are left unchanged.

## Testing

The order subsystem has comprehensive unit tests across three test
files in the library and two in the CLI:

| Test file | Coverage |
|---|---|
| `internal/orders/automation_test.go` | Parse (formula, exec, event orders), Validate (all trigger types, mutual exclusion, missing fields, timeout validation), IsEnabled default/explicit, IsExec, TimeoutOrDefault (defaults and custom), ScopedName (city and rig) |
| `internal/orders/triggers_test.go` | CheckTrigger for all five trigger types: cooldown (never run, due, not due), cron (matched, not matched, already run this minute), condition (pass, fail), event (due, with cursor, cursor past all, not due, nil provider), rig-scoped triggers (cooldown, cron, event use ScopedName), MaxSeqFromLabels (various label configurations) |
| `internal/orders/scanner_test.go` | Scan (basic discovery, empty layers, layer override priority, skip list, disabled filtering, source path recording) |
| `cmd/gc/order_dispatch_test.go` | Dispatcher nil-guard (no orders, manual-only), cooldown dispatch (due, not due, multiple), exec dispatch (due, failure, cooldown, ORDER_DIR env, timeout), rig-scoped dispatch (rig stamping, independent cooldown, qualified pool), rigExclusiveLayers, qualifyPool, effectiveTimeout (default, custom, capped) |
| `cmd/gc/order_run_liveness_test.go` | Live-run checks: a recorded process against a later one given its pid, the timeout bound, ids two runs share, the boot sweep keeping a run still going and releasing ended ones in city and rig stores, the watchdog releasing a run whose close failed and keeping one whose command outlived its controller, the dispatcher and `gc order run` recording the command's process |
| `cmd/gc/cmd_order_test.go` | CLI commands: list (empty, with data, exec type), show (found, not found), check (due, not due), history, findOrder |

All tests use in-memory fakes (`fsys.NewFake()`, `beads.NewMemStore()`,
stubbed `ExecRunner`, `memRecorder`) with no external infrastructure
dependencies. Condition trigger tests use real `sh -c true` and `sh -c false`
commands. See `TESTING.md` for the overall testing philosophy and tier
boundaries.

## Known Limitations

- **No retry on dispatch failure**: Failed orders emit events but
  are not retried. The tracking bead prevents re-fire within the same
  cooldown window, so a failed order must wait for the next trigger
  opening.

- **Cron granularity is minutes**: The cron trigger operates at
  minute-level granularity with simple field matching (`*`, exact
  integer, comma-separated values). It does not support ranges (`1-5`),
  steps (`*/5`), or sub-minute scheduling.

- **Condition trigger blocks the dispatch loop**: `checkCondition()` runs
  `sh -c <check>` synchronously during trigger evaluation. A slow check
  command blocks evaluation of subsequent orders on that lane pass.

- **Event trigger cursor is per-run, not per-dispatch**: The cursor
  position is computed from `seq:<N>` labels on existing order-run beads via
  `MaxSeqFromLabels()`. The controller and `gc order run` fail closed when the
  current event head cannot be read. For side-effecting exec orders, the cursor
  is persisted before the command runs so a crash after execution does not
  replay the same event. Trade-off: a controller crash after the cursor stamp
  and before exec start drops that event for idempotent exec orders; for
  non-idempotent exec orders this is the safer failure mode.

- **A never-run event order does not backfill**: an event order that has no
  run cursor starts at the event head read when its dispatcher was built:
  at controller start, before the controller records `controller.started`,
  or at the reload or rescan that added the order. Events recorded before
  then do not fire it; every matching event recorded after does, however
  many passes the order's first check waits. A rebuild keeps the start and
  the floor of every order the previous dispatcher had. Both are memory
  only: after a controller restart, an order that has run reads once from
  its run cursor, catching up on events recorded while no controller
  watched, and one that has not starts at the new controller's head. An
  order that last ran long ago pays that read once per restart.
  `gc order check` and `GET /v0/orders/check` evaluate from the run cursor
  alone: they do not see the dispatcher's floor, and for an order that has
  never run they read the whole retained history.

- **No hot-add of orders**: Order discovery runs on controller
  start and config reload (via fsnotify). Adding a new
  `order.toml` file requires the config directory watcher to
  trigger a reload; adding a new formula layer directory requires a
  `city.toml` change.

- **Fire-and-forget goroutines**: Dispatch goroutines are not tracked
  by the controller. On shutdown, in-flight dispatches may be
  interrupted mid-execution if the context is canceled.

## See Also

- [Architecture glossary](glossary.md) -- authoritative definitions
  of order, trigger, wisp, formula, and other terms used in this
  document
- [Health Patrol architecture](health-patrol.md) -- the controller
  loop whose ticks wake the orders lane
- [Beads architecture](beads.md) -- the bead store used for tracking
  beads, wisp instantiation via MolCook, and label-based queries
- [Config architecture](config.md) -- FormulaLayers resolution,
  pack expansion, and OrdersConfig
- [Trigger evaluation logic](https://github.com/gastownhall/gascity/blob/main/internal/orders/triggers.go) --
  CheckTrigger implementation for all five trigger types
- [Order discovery](https://github.com/gastownhall/gascity/blob/main/internal/orders/scanner.go) --
  Scan function for formula layer traversal
- [Controller dispatch](https://github.com/gastownhall/gascity/blob/main/cmd/gc/order_dispatch.go) --
  production dispatcher wiring exec and formula orders
- [Event type constants](https://github.com/gastownhall/gascity/blob/main/internal/events/events.go) --
  order.fired, order.completed, order.failed event types
