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
# write made with bd outside gc, a bead created already handed over. A
# target is the session a name belongs to, so a bead moving from one of a
# session's names to another, such as its claim under its id of a bead
# routed to its name, hands it nothing new. A later event that leaves both
# as they were is no hand-off, so a refresh, a status change or a close
# nudges nobody. The events are taken in turn, so a bead moved away from a
# target and back is handed to it again even when both moves fall between
# two runs, and a target that loses the bead before its nudge goes out is
# not nudged. Nothing about the bead's readiness or the target's other work
# is read: a hand-off draws its one nudge whether or not the bead can be
# worked yet.
#
# A mail (a bead of type message) is no hand-off, whoever sent it and
# whoever it is addressed to: it is created with its recipient as assignee,
# but it hands over no work, so this order reads it as naming no target.
# A sender who wants the recipient's turn passes `gc mail send --notify`.
#
# Only a session is nudged: the target must be one of the names under which
# a session's hook finds its work (see the session index below). A pool's
# route names the pool, which no session is called, so it nudges none of
# the pool's members; the pool starts or frees a member for the bead
# itself. A bead assigned to one member nudges that member. A session with
# no provider (a program such as a control dispatcher, which takes no
# prompt) is not nudged, nor is a target that is no session at all. A
# target that wrote the event handing the bead to it, or a later one while
# it holds the bead (its own create or claim), already knows. A write it
# made before that hand-off, such as its claim of the bead before someone
# moved it away and back, does not count.
#
# Each run sends one nudge for each name its pending hand-offs use, naming
# every bead handed over under that name since the previous run, with
# `--delivery queue`, which never waits on a turn. A hand-off uses the name
# the bead gave, so a session handed two beads under two of its names in one
# run, such as its name in one bead's route and its id in the other's
# assignee, gets one nudge under each name. A hand-off a run could not
# deliver, because its nudge or the session read failed or the run was
# killed at its timeout, waits for the next run. The order's trigger
# (orders/nudge-on-route.toml) starts a run only at a later bead event, so
# in a quiet city the hand-off waits for one. Until then the run that could
# not deliver it is on record: a failed nudge or session read as a partial
# outcome, a killed run as a failed one.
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
# The nudge's instruction, after the list of beads handed over.
NUDGE_MESSAGE="${GC_NUDGE_ON_ROUTE_MESSAGE:-check for assigned work}"

PACK_STATE_DIR="${GC_PACK_STATE_DIR:-${GC_CITY_RUNTIME_DIR:-$CITY/.gc/runtime}/packs/core}"
# "beads": the assignee and route each open handed-over bead last showed.
# A bead stays there, however long it shows no event, until an event shows
# it closed, deleted or holding no target. One whose close fell in a span a
# run could not read, which that run records as partial, stays: it draws
# no nudge and costs only its entry.
# "pending": the hand-offs whose nudge has not been delivered yet.
STATE_FILE="$PACK_STATE_DIR/nudge-on-route-state.json"
# Highest event seq processed by the previous run (a bare integer).
SEQ_FILE="$PACK_STATE_DIR/nudge-on-route-seq"
mkdir -p "$PACK_STATE_DIR"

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
    # A catch-up read that holds no event ends the run before the state is
    # read, so a pending hand-off waits for a run whose read holds one.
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

# The bead events above the mark, oldest first, each cut to the fields the
# reduce reads. The bead payload is read as (.payload.bead // .payload): the
# API envelope wraps the bead under .payload.bead while the `gc events` local
# fallback emits the bead fields directly under .payload. A mail's assignee
# is its recipient, not a holder, so a mail event reads as naming no target.
NORM="$(printf '%s\n' "$EVENTS" | jq -n -R -c --argjson last "$LAST_SEQ" '
    def str: if type == "string" then . else "" end;
    [inputs
     | try fromjson catch empty
     | objects
     | select((.seq | type) == "number" and .seq > $last)
     | select(.type == "bead.created" or .type == "bead.updated"
              or .type == "bead.closed" or .type == "bead.deleted")
     | (.payload as $p
        | if ($p | type) == "object" then ($p.bead // $p) else null end) as $b
     | select(($b | type) == "object" and ($b.id | type) == "string" and $b.id != "")
     | ($b.issue_type == "message") as $mail
     | {seq, type, actor: (.actor | str), id: $b.id,
        status: ($b.status | str),
        assignee: (if $mail then "" else ($b.assignee | str) end),
        routed_to: (if $mail then "" else ((($b.metadata // {}) | if type == "object" then .["gc.routed_to"] else null end) | str) end)}]
    | sort_by(.seq)')" || NORM=""

# Whose names the read and the pending hand-offs hold. One read of the city's
# open sessions indexes each by id, name, session_name and alias: the names
# under which its hook finds work assigned to it
# (config.Agent.EffectiveWorkQuery). The reduce counts a holder as the
# session its name belongs to, and the verdicts below take the same index. A
# read that names no holder, beside a state with nothing pending, needs no
# index. A session read that fails moves nothing, so the next run reads the
# same events again.
IDX='{}'
if printf '%s' "$NORM" | jq -e 'any(.[]; .assignee != "" or .routed_to != "")' >/dev/null 2>&1 \
    || jq -e '.pending | arrays | length > 0' "$STATE_IN" >/dev/null 2>&1; then
    if ! SESSIONS="$(gc session list --json 2>/dev/null)" \
        || ! IDX="$(printf '%s' "$SESSIONS" | jq -c -e '
              if (.sessions | type) != "array" then error("no sessions array") else . end
              | [.sessions[] | select(.closed != true)]
              | reduce .[] as $s ({};
                  reduce ([$s.id, $s.name, $s.session_name, $s.alias]
                          | map(select(type == "string" and . != "")) | unique)[] as $k
                    (.; .[$k] = {id: $s.id, provider: ($s.provider // "")}))' 2>/dev/null)"; then
        order_outcome_scope_skipped "sessions" "gc session list failed; the mark stays at $LAST_SEQ for the next run"
        order_outcome_write
        echo "nudge-on-route: gc session list failed; the mark stays at $LAST_SEQ for the next run" >&2
        exit 0
    fi
fi

# Reduce the events above the mark to the next state. Each bead's events are
# taken in turn, starting from the assignee and route the state last saw for
# it: a close or a delete drops the bead, and otherwise an event's assignee
# and route are its holders, each counted as the session its name belongs
# to (a name no session carries counts as itself). A holder the event before
# did not have opens a hand-off, which ends when that holder leaves the
# bead. So a hand-off superseded inside the read reaches no one, a bead moved
# away from its holder and back is handed to it again, and a holder shown
# under another of its names opens none. The last event read is the bead as
# the state keeps it. A hand-off carries, for the self check below, the
# actors of the event that opened it and of each later event while its
# holder keeps the bead. A hand-off still pending from an earlier run is
# carried the same way: it takes the actors of this read's events while its
# holder keeps the bead, and it ends when the holder leaves the bead, even if
# the bead comes back. The events go in on stdin and the state and the index
# from files, so none of them is an argument.
REDUCED="$(printf '%s' "$NORM" | jq -c \
    --rawfile st "$STATE_IN" \
    --slurpfile idxs <(printf '%s\n' "$IDX") '
    def holders($idx):
        reduce ([.assignee, .routed_to][] | strings | select(. != "")) as $n ({};
            ($idx[$n].id // $n) as $k | if has($k) then . else .[$k] = $n end);
    $idxs[0] as $idx
    | ($st | try fromjson catch null) as $raw
    | (if ($raw | type) == "object" and ($raw.beads | type) == "object" then $raw.beads else {} end) as $beads0
    | (if ($raw | type) == "object" and ($raw.pending | type) == "array" then $raw.pending else [] end
       | map(select(type == "object" and (.bead | type) == "string" and (.target | type) == "string"))) as $pending0
    | (group_by(.id)
       | map(. as $evs
             | $evs[-1] as $fin
             | (($beads0[$fin.id] // {}) | holders($idx)) as $held0
             | (reduce $evs[] as $e (
                  {held: $held0,
                   open: ([$pending0[]
                           | select(.bead == $fin.id)
                           | (.target as $t | $idx[$t].id // $t) as $k
                           | select($held0 | has($k))
                           | {key: $k, value: (. + {writers: ((.writers | arrays) // [])})}]
                          | from_entries)};
                  if $e.type == "bead.deleted" or $e.status == "closed" then {held: {}, open: {}}
                  else ($e | holders($idx)) as $now
                       | .held as $was
                       | {held: $now,
                          open: (.open
                                 | with_entries(select(.key as $k | $now | has($k)))
                                 | reduce ($now | keys_unsorted[]) as $k (.;
                                     if $was | has($k) then
                                       (if has($k) then .[$k].writers += [$e.actor] else . end)
                                     else
                                       .[$k] = {bead: $e.id, target: $now[$k], seq: $e.seq, writers: [$e.actor]}
                                     end))}
                  end)) as $end
             | {id: $fin.id,
                entry: (if $fin.type == "bead.deleted" or $fin.status == "closed"
                           or ($fin.assignee == "" and $fin.routed_to == "") then null
                        else {assignee: $fin.assignee, routed_to: $fin.routed_to} end),
                handoffs: [$end.open[] | .writers |= (map(strings | select(. != "")) | unique)]})) as $reduced
    | ($reduced | map({key: .id, value: .entry}) | from_entries) as $touched
    | (($beads0 | with_entries(.key as $k | select(($touched | has($k)) | not)))
       + ($touched | with_entries(select(.value != null)))) as $beads1
    | ([($pending0[] | select(.bead as $b | $touched | has($b) | not)), ($reduced[] | .handoffs[])]
       | map(. as $h
             | select(($beads1[$h.bead] // null) as $e
                      | $e != null and ($e | holders($idx) | has($h.target | $idx[.].id // .))))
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

# Each pending hand-off's verdict: nudge, or why not. A target that is no
# open session's name (a pool, a person, a session not yet created), a
# session with no provider, and a target that wrote one of its own
# hand-off's events are dropped from the pending list: a hand-off to a name
# outside the index is one no session's hook shows. The index goes in on
# stdin and the state from its file, so neither is an argument.
JUDGED="$(printf '%s' "$IDX" | jq -c --slurpfile st "$STATE_FILE" '
    . as $idx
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

# Each target's nudge is saved as it lands, so a run killed at the order's
# timeout sends again at most the nudge in flight. A failed nudge stays
# pending for the next run.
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
    echo "nudge-on-route: sent $NUDGED nudge(s)${SKIPPED:+; hand-offs not nudged: $SKIPPED}"
fi
