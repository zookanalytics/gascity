#!/usr/bin/env bash
# nudge-on-route — tell a session, once, that a bead was handed to it.
#
# `gc sling` does not nudge warm-idle workers (issue #1129, closed by
# design: cities that reuse warm workers were told to "introduce orders
# that trigger on new beads being created and manually nudge the workers
# in the warm set"). A session reads its hook only in a turn, so without a
# nudge an idle session does not learn of a bead handed to it until
# something else gives it one.
#
# A hand-off is a bead's assignee or metadata.gc.routed_to coming to name a
# target it named neither of before, whoever wrote it: gc's own writes, a
# write made with bd outside gc, a bead created already handed over. The
# script reads bead.created, bead.updated, bead.closed and bead.deleted
# events oldest first and keeps, per open bead, the assignee and route it
# last saw. A later event that leaves both as they were is no hand-off, so a
# refresh, a status change or a close nudges nobody. A closed or deleted
# bead is forgotten. Nothing about the bead's readiness or the target's
# other work is read: a hand-off draws its one nudge whether or not the bead
# can be worked yet.
#
# Only a session is nudged: the target must be the id, name or alias of a
# session `gc session list` reports. A pool's route names the pool, which no
# session is called, so it nudges none of the pool's members; the pool
# starts or frees a member for the bead itself. A bead assigned to one
# member nudges that member. A session with no provider (a program such as
# a control dispatcher, which takes no prompt) is not nudged, nor is a
# target that is no session at all. A target that wrote one of the bead's
# events showing it as the holder (its own claim or create) already knows.
#
# Each run nudges each target once, naming every bead handed to it since
# the previous run, with `--delivery queue`: an idle session gets the nudge
# at once, a busy one at its next boundary, and the run never waits on a
# turn. A session that is not running gets it when it next runs.
#
# State lives in $GC_PACK_STATE_DIR, so it is city- and pack-scoped:
#   - nudge-on-route-seq: the highest event seq the previous run read.
#   - nudge-on-route-state.json: "beads", the assignee and route each open
#     handed-over bead last showed, and "pending", the hand-offs whose
#     nudge has not been delivered yet.
# A run saves the state, with its hand-offs pending, before it moves the
# mark, and saves it again after each target's nudge, so a run killed at
# the order's timeout loses nothing: the next run nudges what is still
# pending. A nudge that fails stays pending for the next run, until its
# bead is handed elsewhere or closes.
#
# Two windows. The controller fires this order on its own cadence, with no
# promise about the gap between fires. Each run reads the fast window
# (GC_NUDGE_ON_ROUTE_LOOKBACK, 2m); when its seqs do not reach back to the
# mark, the run re-reads the catch-up window
# (GC_NUDGE_ON_ROUTE_MAX_LOOKBACK, 1h), which is also the first run's read.
# A span that even the catch-up read misses, or a seq that went backwards,
# is declared as a partial run (order_outcome.sh), which the controller
# records as order.skipped, rather than dropped silently.
#
# Runs as an exec order (no LLM, no agent, no wisp).
set -euo pipefail

__SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
# shellcheck disable=SC1091
. "$__SCRIPT_DIR/_bd_trace.sh" "nudge-on-route"
# shellcheck disable=SC1091
. "$__SCRIPT_DIR/order_outcome.sh"

# jq is a hard dependency: without it the event stream cannot be decoded
# and every nudge would be silently skipped. Fail loud at startup.
if ! command -v jq >/dev/null 2>&1; then
    echo "nudge-on-route: jq is required but not found in PATH" >&2
    exit 1
fi

CITY="${GC_CITY:-.}"
# Fast window, read on every run that has a usable seq mark. It only needs to
# cover the usual gap between two fires: when its seqs do not reach back to
# the mark, the gap is detected and caught up from MAX_LOOKBACK.
LOOKBACK="${GC_NUDGE_ON_ROUTE_LOOKBACK:-2m}"
# Catch-up window: the read used when there is no usable seq mark (first
# run, garbage, or a mark above the log head) or the fast read missed
# events. The real cut is the persisted high-water seq; this only bounds the
# read. GC_NUDGE_ON_ROUTE_WINDOW is the earlier name of this setting and is
# still honored.
MAX_LOOKBACK="${GC_NUDGE_ON_ROUTE_MAX_LOOKBACK:-${GC_NUDGE_ON_ROUTE_WINDOW:-1h}}"
# How long the state keeps a handed-over bead that shows no event at all. A
# bead leaves the state when it closes, is deleted or holds no target, so
# this only bounds the state against a close the order never read (one in a
# span it skipped). A bead still handed over and silent for longer than this
# draws one more nudge at its next change. Accepts a simple Ns / Nm / Nh
# duration.
RETENTION="${GC_NUDGE_ON_ROUTE_RETENTION:-720h}"
# The nudge's instruction, after the list of beads handed over.
NUDGE_MESSAGE="${GC_NUDGE_ON_ROUTE_MESSAGE:-check for assigned work}"

PACK_STATE_DIR="${GC_PACK_STATE_DIR:-${GC_CITY_RUNTIME_DIR:-$CITY/.gc/runtime}/packs/core}"
STATE_FILE="$PACK_STATE_DIR/nudge-on-route-state.json"
# Highest event seq processed by the previous run (a bare integer).
SEQ_FILE="$PACK_STATE_DIR/nudge-on-route-seq"
mkdir -p "$PACK_STATE_DIR"

# Convert a simple Go-style duration (Ns/Nm/Nh) to whole seconds.
duration_to_seconds() {
    case "$1" in
        *h) echo $(( ${1%h} * 3600 )) ;;
        *m) echo $(( ${1%m} * 60 )) ;;
        *s) echo "${1%s}" ;;
        *)  echo "$1" ;;
    esac
}

RETENTION_S="$(duration_to_seconds "$RETENTION")"
# A retention shorter than the catch-up window lets a catch-up read see a
# bead the state has already forgotten, which costs a duplicate nudge, so
# warn and run. The catch-up window itself only goes to `gc events --since`,
# which takes any Go duration (1h30m, 1.5h), so the check is skipped, never
# fatal, when it is not a single Ns / Nm / Nh term.
if [[ "$MAX_LOOKBACK" =~ ^[0-9]+[smh]?$ ]] \
    && [ "$RETENTION_S" -lt "$(duration_to_seconds "$MAX_LOOKBACK")" ]; then
    echo "nudge-on-route: GC_NUDGE_ON_ROUTE_RETENTION ($RETENTION) is shorter than GC_NUDGE_ON_ROUTE_MAX_LOOKBACK ($MAX_LOOKBACK); a catch-up read can nudge a forgotten bead again" >&2
fi

# read_events reads `gc events --since <window>` into EVENTS and sets
# LOW_SEQ/HEAD_SEQ to its lowest and highest parseable seq (empty when it
# holds none). Best-effort: a failed read (API down) exits 0 with the mark
# untouched, so it never crashes the controller's order loop. The read is
# unfiltered: `gc events --type` takes a single exact type and four bead
# event types are needed. Each line is parsed on its own (`fromjson?`), so
# one malformed line — the local fallback reads events.jsonl, which can hold
# a torn write — never drops the rest.
read_events() {
    EVENTS="$(gc events --since "$1" 2>/dev/null)" || exit 0
    _seqs="$(printf '%s\n' "$EVENTS" | jq -R -r 'fromjson? | .seq? | numbers | floor' 2>/dev/null | sort -n)" || _seqs=""
    # First and last line by parameter expansion, never a reader that exits
    # early: once the list outgrows the pipe, `| head -1` kills its writer
    # with SIGPIPE, and under pipefail the whole run with it.
    LOW_SEQ="${_seqs%%$'\n'*}"
    HEAD_SEQ="${_seqs##*$'\n'}"
}

# report_partial says why this run could not evaluate every event since the
# mark: on stderr, and as a partial outcome that the controller records as
# order.skipped instead of a bare order.completed.
report_partial() {
    echo "nudge-on-route: $1" >&2
    order_outcome_set partial "$1"
    order_outcome_write
}

# Highest seq the previous run evaluated; anything but digits is no mark.
LAST_SEQ="$(cat "$SEQ_FILE" 2>/dev/null || true)"
case "$LAST_SEQ" in ''|*[!0-9]*) LAST_SEQ=0 ;; *) LAST_SEQ=$((10#$LAST_SEQ)) ;; esac

# City event seqs are contiguous across all types, so the fast read covers
# everything since the mark exactly when its lowest seq is at most mark+1 and
# its head has not gone below the mark. A seq the reader omitted can only
# force an extra catch-up read, never false coverage.
FAST_OK=0
if [ "$LAST_SEQ" -gt 0 ]; then
    read_events "$LOOKBACK"
    if [ -n "$HEAD_SEQ" ] && [ "$LOW_SEQ" -le $((LAST_SEQ + 1)) ] && [ "$HEAD_SEQ" -ge "$LAST_SEQ" ]; then
        FAST_OK=1
    fi
fi
if [ "$FAST_OK" -eq 0 ]; then
    read_events "$MAX_LOOKBACK"
    [ -n "$HEAD_SEQ" ] || exit 0
    # Event log reset/rebuilt below our mark: start over rather than wedge.
    if [ "$HEAD_SEQ" -lt "$LAST_SEQ" ]; then
        report_partial "event seq went backwards ($HEAD_SEQ < $LAST_SEQ); resetting mark"
        LAST_SEQ=0
    fi
    # The catch-up read has no wider fallback: when it starts above the mark
    # (a gap longer than MAX_LOOKBACK, or an events walk cut short by its
    # time budget) the span below it is lost. Say so, then evaluate what was
    # read and advance as usual; holding the mark would livelock under
    # sustained load, since every run would hit the same limit.
    if [ "$LAST_SEQ" -gt 0 ] && [ "$LOW_SEQ" -gt $((LAST_SEQ + 1)) ]; then
        report_partial "catch-up read starts at seq $LOW_SEQ above mark $LAST_SEQ; $((LOW_SEQ - LAST_SEQ - 1)) older event(s) not evaluated"
    fi
fi

# Seq mark persisted so far; advance_seq only ever moves it forward.
CUR_SEQ="$LAST_SEQ"

# advance_seq moves the persisted high-water mark to $1 (default: the newest
# event read, whatever its type), so the next run starts where this one
# stopped. Atomic temp+rename.
advance_seq() {
    _to="${1:-$HEAD_SEQ}"
    [ "$_to" -gt "$CUR_SEQ" ] || return 0
    _tmp="$(mktemp "$PACK_STATE_DIR/.nudge-on-route-seq.XXXXXX")"
    printf '%s\n' "$_to" > "$_tmp"
    mv -f "$_tmp" "$SEQ_FILE"
    CUR_SEQ="$_to"
}

# save_state writes STATE atomically (temp file in the same dir, then rename).
save_state() {
    _tmp="$(mktemp "$PACK_STATE_DIR/.nudge-on-route-state.XXXXXX")"
    printf '%s\n' "$STATE" > "$_tmp"
    mv -f "$_tmp" "$STATE_FILE"
}

# The state as the previous run left it, read from the file rather than an
# argument, which Linux caps at 128 KiB. A missing, corrupt or unknown-shape
# file reads as empty (the reduce below normalizes it).
STATE_IN=/dev/null
if [ -r "$STATE_FILE" ]; then
    STATE_IN="$STATE_FILE"
fi
NOW="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

# Reduce the events above the mark to the next state. Per bead, the last
# event read is the bead as it stands: closed or deleted drops it; otherwise
# its assignee and route are kept, and each of them that the state held for
# neither is a hand-off. The bead payload is read as (.payload.bead //
# .payload): the API envelope wraps the bead under .payload.bead while the
# `gc events` local fallback emits the bead fields directly under .payload.
# A hand-off carries the actors of the batch's events that showed its target
# as the holder, for the self check below. Pending hand-offs whose bead no
# longer holds their target are dropped, and so are beads the state kept
# past RETENTION without an event.
REDUCED="$(printf '%s\n' "$EVENTS" | jq -n -R -c \
    --argjson last "$LAST_SEQ" \
    --rawfile st "$STATE_IN" \
    --arg now "$NOW" \
    --argjson keep "$RETENTION_S" '
    def str: if type == "string" then . else "" end;
    ($st | try fromjson catch null) as $raw
    | (if ($raw | type) == "object" and ($raw.beads | type) == "object" then $raw.beads else {} end) as $beads0
    | (if ($raw | type) == "object" and ($raw.pending | type) == "array" then $raw.pending else [] end) as $pending0
    | ([inputs
        | try fromjson catch empty
        | objects
        | select((.seq | type) == "number" and .seq > $last)
        | select(.type == "bead.created" or .type == "bead.updated"
                 or .type == "bead.closed" or .type == "bead.deleted")
        | (.payload as $p
           | if ($p | type) == "object" then ($p.bead // $p) else null end) as $b
        | select(($b | type) == "object" and ($b.id | type) == "string" and $b.id != "")
        | {seq, type, actor: (.actor | str), id: $b.id,
           status: ($b.status | str),
           assignee: ($b.assignee | str),
           routed_to: ((($b.metadata // {}) | if type == "object" then .["gc.routed_to"] else null end) | str)}]
       | sort_by(.seq)
       | group_by(.id)
       | map(. as $evs
             | $evs[-1] as $fin
             | ($beads0[$fin.id] // {}) as $prev
             | if $fin.type == "bead.deleted" or $fin.status == "closed" then
                 {id: $fin.id, entry: null, handoffs: []}
               else
                 {id: $fin.id,
                  entry: (if $fin.assignee == "" and $fin.routed_to == "" then null
                          else {assignee: $fin.assignee, routed_to: $fin.routed_to, seen: $now} end),
                  handoffs: ([$fin.assignee, $fin.routed_to]
                             | map(select(. != "")) | unique
                             | map(. as $t
                                   | select(($prev.assignee // "") != $t and ($prev.routed_to // "") != $t)
                                   | {bead: $fin.id, target: $t, seq: $fin.seq,
                                      writers: ([$evs[] | select(.assignee == $t or .routed_to == $t) | .actor]
                                                | map(select(. != "")) | unique)}))}
               end)) as $reduced
    | ($reduced | map({key: .id, value: .entry}) | from_entries) as $touched
    | (($beads0
        | with_entries(.key as $k | select(($touched | has($k)) | not))
        | with_entries(select(((.value.seen // "") | try fromdateiso8601 catch 0) as $t
                              | (now - $t) <= $keep)))
       + ($touched | with_entries(select(.value != null)))) as $beads1
    | ([$pending0[], ($reduced[] | .handoffs[])]
       | map(select(type == "object" and (.bead | type) == "string" and (.target | type) == "string"))
       | map(. as $h
             | select(($beads1[$h.bead] // null) as $e
                      | $e != null and ($e.assignee == $h.target or $e.routed_to == $h.target)))
       | unique_by([.bead, .target])) as $pending1
    | {beads: $beads1, pending: $pending1}')" || REDUCED=""
if [ -z "$REDUCED" ]; then
    echo "nudge-on-route: could not reduce the event read and the saved state; the mark stays at $LAST_SEQ" >&2
    exit 1
fi

# Save the state with this batch's hand-offs pending, then move the mark: a
# run killed between the two re-reads the batch, which finds every hand-off
# already in the state and adds none.
STATE="$REDUCED"
save_state
advance_seq

if [ "$(printf '%s' "$STATE" | jq '.pending | length')" -eq 0 ]; then
    exit 0
fi

# Who the pending hand-offs reach. One read of the city's open sessions
# indexes each by id, name, session_name and alias, the names
# `gc session nudge` resolves. A read that fails leaves the hand-offs
# pending for the next run.
if ! SESSIONS="$(gc session list --json 2>/dev/null)" \
    || ! printf '%s' "$SESSIONS" | jq -e '(.sessions | type) == "array"' >/dev/null 2>&1; then
    order_outcome_scope_skipped "sessions" "gc session list failed; the hand-offs stay pending for the next run"
    order_outcome_write
    echo "nudge-on-route: gc session list failed; the hand-offs stay pending for the next run" >&2
    exit 0
fi

# Each pending hand-off's verdict: nudge, or why not. A target that is no
# open session's name (a pool, a person, a session not yet created), a
# session with no provider, and a target that wrote one of the bead's
# events as its holder are dropped from the pending list. The sessions go
# in on stdin and the state from its file, so neither is an argument.
JUDGED="$(printf '%s' "$SESSIONS" | jq -c --slurpfile st "$STATE_FILE" '
    ([.sessions[] | select(.closed != true)]
     | reduce .[] as $s ({};
         reduce ([$s.id, $s.name, $s.session_name, $s.alias]
                 | map(select(type == "string" and . != "")) | unique)[] as $k
           (.; .[$k] = {id: $s.id, provider: ($s.provider // "")}))) as $idx
    | ($st[0].pending
       | map(. as $h
             | ($idx[$h.target] // null) as $sess
             | . + {verdict: (
                   if $sess == null then "no-session"
                   elif ($sess.provider | type) != "string" or $sess.provider == "" then "no-provider"
                   elif any(($h.writers // [])[]; . == $h.target or (($idx[.] // {}).id == $sess.id)) then "self"
                   else "nudge" end)})) as $judged
    | {state: ($st[0] + {pending: [$judged[] | select(.verdict == "nudge") | del(.verdict)]}),
       skipped: ([$judged[] | select(.verdict != "nudge") | .verdict] | group_by(.) | map({key: .[0], value: length}) | from_entries)}')"
STATE="$(printf '%s' "$JUDGED" | jq -c '.state')"
SKIPPED="$(printf '%s' "$JUDGED" | jq -r '.skipped | to_entries | map("\(.value) \(.key)") | join(", ")')"
save_state

TARGETS="$(printf '%s' "$STATE" | jq -r '[.pending[].target] | unique | .[]')"
NUDGED=0
FAILED=0
while IFS= read -r target; do
    [ -n "$target" ] || continue
    beads="$(printf '%s' "$STATE" | jq -r --arg t "$target" \
        '[.pending[] | select(.target == $t) | .bead] | unique | join(", ")')"
    if gc session nudge "$target" "$beads handed to you: $NUDGE_MESSAGE" --delivery queue </dev/null >/dev/null 2>&1; then
        STATE="$(printf '%s' "$STATE" | jq -c --arg t "$target" '.pending |= map(select(.target != $t))')"
        save_state
        NUDGED=$((NUDGED + 1))
    else
        FAILED=$((FAILED + 1))
        order_outcome_scope_skipped "$target" "gc session nudge failed; its hand-offs ($beads) stay pending for the next run"
    fi
done <<TARGETS
$TARGETS
TARGETS

if [ "$FAILED" -gt 0 ]; then
    order_outcome_write
    echo "nudge-on-route: $FAILED nudge(s) failed; their hand-offs stay pending for the next run" >&2
fi
if [ "$NUDGED" -gt 0 ] || [ -n "$SKIPPED" ]; then
    echo "nudge-on-route: nudged $NUDGED session(s)${SKIPPED:+; hand-offs not nudged: $SKIPPED}"
fi
