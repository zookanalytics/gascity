//go:build unix

package core

import (
	"encoding/json"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// nudgeOnRouteScriptPath is the on-disk copy of the nudge-on-route order's
// script. The test runs it, so it needs a real path.
const nudgeOnRouteScriptPath = "assets/scripts/nudge-on-route.sh"

// nudgeOnRouteEnvKeys are the settings that would point the script at a live
// session's city, state, trace or outcome file. The test supplies its own.
var nudgeOnRouteEnvKeys = map[string]struct{}{
	"GC_CITY":                         {},
	"GC_CITY_RUNTIME_DIR":             {},
	"GC_PACK_STATE_DIR":               {},
	"GC_BD_TRACE_JSON":                {},
	"GC_ORDER_OUTCOME_FILE":           {},
	"GC_NUDGE_ON_ROUTE_WINDOW":        {},
	"GC_NUDGE_ON_ROUTE_LOOKBACK":      {},
	"GC_NUDGE_ON_ROUTE_MAX_LOOKBACK":  {},
	"GC_NUDGE_ON_ROUTE_MESSAGE":       {},
	"FAKE_SESSION_LIST_FAILS":         {},
	"FAKE_NUDGE_REQUIRES_QUEUE":       {},
	"FAKE_NUDGE_KILLS_SCRIPT_AT_CALL": {},
}

// nudgeOnRouteSessions is a `gc session list --json` document as a city's
// API serves it, sampled from a live city with its names and paths replaced.
// Its rows are the target kinds the order tells apart:
//   - gascity/refinery: a configured named session, asleep, with a provider.
//   - polecat-gc-s-p1: a pool member with no alias; its template
//     gascity/polecat is the pool's route.
//   - gascity/hicks: a pool member with an alias, in pool gascity/polecat-codex.
//   - gascity/core.control-dispatcher: a program session, which carries no
//     provider key at all.
//   - gascity/ga-sit1: a session named for a bead, whose session_name differs
//     from its alias.
//   - mayor: an unscoped named session, asleep.
const nudgeOnRouteSessions = `{"schema_version":"1","ok":true,"filters":{},"sessions":[` +
	`{"id":"gc-s-ref","name":"gascity/refinery","template":"gascity/refinery","provider":"claude-watch","state":"asleep","title":"gascity/refinery","rig":"gascity","alias":"gascity/refinery","agent_name":"gascity/refinery","work_dir":"/city/.gc/worktrees/gascity/refinery","session_name":"gascity--refinery","created_at":"2026-11-28T20:13:03Z","last_active":"","last_nudge_delivered_at":"2026-12-20T00:25:44Z","attached":false,"closed":false,"running":false,"reason":"idle"},` +
	`{"id":"gc-s-p1","name":"polecat-gc-s-p1","template":"gascity/polecat","provider":"claude","state":"active","title":"gascity/polecat-1","rig":"gascity","agent_name":"gascity/polecat-1","work_dir":"/city/.gc/worktrees/gascity/polecats/polecat-1","session_name":"polecat-gc-s-p1","created_at":"2026-12-20T00:26:02Z","last_active":"2026-12-20T00:32:14Z","attached":false,"closed":false,"running":true},` +
	`{"id":"gc-s-hicks","name":"gascity/hicks","template":"gascity/polecat-codex","provider":"codex","state":"active","title":"gascity/hicks","rig":"gascity","alias":"gascity/hicks","agent_name":"gascity/hicks","work_dir":"/city/.gc/worktrees/gascity/polecat-codex/hicks","session_name":"polecat-codex-gc-s-hicks","created_at":"2026-12-20T00:26:24Z","last_active":"2026-12-20T00:32:14Z","attached":false,"closed":false,"running":true},` +
	`{"id":"gc-s-cd","name":"gascity/core.control-dispatcher","template":"gascity/core.control-dispatcher","state":"active","title":"gascity/core.control-dispatcher","rig":"gascity","alias":"gascity/core.control-dispatcher","agent_name":"gascity/core.control-dispatcher","work_dir":"/city/rigs/gascity","session_name":"core__control-dispatcher-gc-s-cd","created_at":"2026-12-20T00:20:50Z","last_active":"2026-12-20T00:21:00Z","attached":false,"closed":false,"running":true},` +
	`{"id":"gc-s-sit","name":"gascity/ga-sit1","template":"gascity/converse","provider":"claude","state":"active","title":"ga-sit1","rig":"gascity","alias":"gascity/ga-sit1","agent_name":"gascity/ga-sit1","work_dir":"/city/.gc/worktrees/gascity/converse/ga-sit1","session_name":"s-gc-s-sit","created_at":"2026-12-20T00:21:34Z","last_active":"2026-12-20T00:32:14Z","attached":true,"closed":false,"running":true},` +
	`{"id":"gc-s-mayor","name":"mayor","template":"mayor","provider":"claude","state":"asleep","title":"mayor","alias":"mayor","agent_name":"mayor","work_dir":"/city/.gc/agents/mayor","session_name":"mayor","created_at":"2026-12-15T05:39:10Z","last_active":"","attached":false,"closed":false,"running":false,"reason":"idle"}` +
	`]}`

// routeEvent renders one bead event the way `gc events` serves it: the API
// envelope with the bead under payload.bead, an unset assignee as null, and
// gc.routed_to in the bead's metadata when set. Its fields are the ones a
// live city's events carry; the script reads seq, type, actor and the bead.
func routeEvent(seq int, typ, actor, id, status, assignee, routedTo string) string {
	bead := map[string]any{
		"id":         id,
		"title":      "work " + id,
		"status":     status,
		"issue_type": "task",
		"assignee":   nil,
		"metadata":   map[string]any{},
	}
	if assignee != "" {
		bead["assignee"] = assignee
	}
	if routedTo != "" {
		bead["metadata"] = map[string]any{"gc.routed_to": routedTo}
	}
	ev := map[string]any{
		"seq":     seq,
		"type":    typ,
		"ts":      "2026-12-19T17:21:06.241805-07:00",
		"actor":   actor,
		"subject": id,
		"payload": map[string]any{"bead": bead},
	}
	data, err := json.Marshal(ev)
	if err != nil {
		panic(err) // a map of strings and ints always marshals
	}
	return string(data)
}

// mailEvent renders one event of an open mail bead the way `gc events` serves it,
// sampled from a live city's context-cycle mail with its names replaced: the
// bead is of type message, its assignee is the recipient and its from the
// sender, and the city's cache writes it under the actor cache-reconcile. A
// mail a session sends itself carries the auto-handoff labels and dedup key.
func mailEvent(seq int, typ, id, to, from string) string {
	labels := []string{"priority:1", "thread:thread-" + id}
	metadata := map[string]any{
		"mail.from_display":    from,
		"mail.from_session_id": "gc-s-from",
	}
	if to == from {
		labels = append([]string{"gc:archive-after-inject", "gc:auto-handoff"}, labels...)
		metadata["mail.dedup_key"] = "auto-handoff:" + to
	}
	bead := map[string]any{
		"id":         id,
		"title":      "context cycle",
		"status":     "open",
		"issue_type": "message",
		"created_at": "2027-01-02T05:23:58Z",
		"assignee":   to,
		"from":       from,
		"labels":     labels,
		"metadata":   metadata,
		"ephemeral":  true,
	}
	ev := map[string]any{
		"seq":     seq,
		"type":    typ,
		"ts":      "2027-01-01T22:24:21.793968-07:00",
		"actor":   "cache-reconcile",
		"subject": id,
		"run_id":  id,
		"ok":      true,
		"payload": map[string]any{"bead": bead},
	}
	data, err := json.Marshal(ev)
	if err != nil {
		panic(err) // a map of strings, ints and bools always marshals
	}
	return string(data)
}

// flatEvent re-renders ev with the bead's fields directly under payload, the
// shape the raw bead snapshot in .gc/events.jsonl takes.
func flatEvent(t *testing.T, ev string) string {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(ev), &m); err != nil {
		t.Fatalf("decode event: %v", err)
	}
	payload, ok := m["payload"].(map[string]any)
	if !ok {
		t.Fatalf("event has no payload object: %s", ev)
	}
	m["payload"] = payload["bead"]
	data, err := json.Marshal(m)
	if err != nil {
		t.Fatalf("encode event: %v", err)
	}
	return string(data)
}

// nudgeOnRouteFake is the fake `gc` the script runs against. `gc events`
// answers the file fastEvents for --since 2m and the file events for any
// other window (or events alone when fastEvents is empty). `gc session list
// --json` answers the file sessions, and fails when FAKE_SESSION_LIST_FAILS
// is set. `gc session nudge` exits 1 for a target
// with a marker file under failDir; with FAKE_NUDGE_REQUIRES_QUEUE set it
// exits 75 unless the call asks for --delivery queue, as a wait-idle nudge
// that would block on a busy session; and its FAKE_NUDGE_KILLS_SCRIPT_AT_CALL'th
// call kills the script, as the order's timeout would.
type nudgeOnRouteFake struct {
	events     string
	fastEvents string
	sessions   string
	failDir    string
}

func (f nudgeOnRouteFake) body() string {
	fast := f.fastEvents
	if fast == "" {
		fast = f.events
	}
	var b strings.Builder
	b.WriteString(`case "$1" in
events)
  case "$*" in
    *"--since 2m"*) cat '` + fast + `' ;;
    *) cat '` + f.events + `' ;;
  esac ;;
session)
  if [ "$2" = list ]; then
    [ -z "${FAKE_SESSION_LIST_FAILS:-}" ] || exit 1
    cat '` + f.sessions + `'
  elif [ "$2" = nudge ]; then
    n=$(grep -c '^gc session nudge ' '` + filepath.Join(f.failDir, "gc.log") + `' 2>/dev/null || true)
    if [ -n "${FAKE_NUDGE_KILLS_SCRIPT_AT_CALL:-}" ] && [ "$n" = "$FAKE_NUDGE_KILLS_SCRIPT_AT_CALL" ]; then
      kill -9 $PPID
      exit 1
    fi
    if [ -n "${FAKE_NUDGE_REQUIRES_QUEUE:-}" ]; then
      case "$*" in *" --delivery queue"*) ;; *) echo "would wait for idle" >&2; exit 75 ;; esac
    fi
    if [ -e '` + f.failDir + `/fail/'"$3" ]; then exit 1; fi
  fi ;;
esac
exit 0
`)
	return b.String()
}

// nudgeOnRouteRig is one test's fake gc, its log and the order's state dir.
type nudgeOnRouteRig struct {
	t        *testing.T
	dir      string
	binDir   string
	logPath  string
	stateDir string
	events   string
	sessions string
}

// newNudgeOnRouteRig writes events (one per line) as the read every window
// answers and returns the rig. The fake gc logs into dir/gc.log.
func newNudgeOnRouteRig(t *testing.T, events ...string) *nudgeOnRouteRig {
	t.Helper()
	if _, err := exec.LookPath("jq"); err != nil {
		t.Skip("jq not available; nudge-on-route.sh requires it")
	}
	dir := t.TempDir()
	r := &nudgeOnRouteRig{t: t, dir: dir, stateDir: filepath.Join(dir, "state"), events: filepath.Join(dir, "events.jsonl")}
	r.setEvents(events...)
	r.binDir = t.TempDir()
	r.logPath = filepath.Join(dir, "gc.log")
	r.sessions = filepath.Join(dir, "sessions.json")
	if err := os.WriteFile(r.sessions, []byte(nudgeOnRouteSessions+"\n"), 0o644); err != nil {
		t.Fatalf("write sessions: %v", err)
	}
	r.writeFake("")
	return r
}

// writeFake (re)writes the fake gc; fastEvents, when set, is the file its
// --since 2m read answers.
func (r *nudgeOnRouteRig) writeFake(fastEvents string) {
	r.t.Helper()
	script := "#!/bin/sh\nprintf 'gc %s\\n' \"$*\" >> " + r.logPath + "\n" +
		nudgeOnRouteFake{events: r.events, fastEvents: fastEvents, sessions: r.sessions, failDir: r.dir}.body()
	if err := os.WriteFile(filepath.Join(r.binDir, "gc"), []byte(script), 0o755); err != nil {
		r.t.Fatalf("write fake gc: %v", err)
	}
}

// setEvents replaces what the fake's event read answers.
func (r *nudgeOnRouteRig) setEvents(events ...string) {
	r.t.Helper()
	if err := os.WriteFile(r.events, []byte(strings.Join(events, "\n")+"\n"), 0o644); err != nil {
		r.t.Fatalf("write events: %v", err)
	}
}

// failNudgesTo makes every nudge to target fail until cleared.
func (r *nudgeOnRouteRig) failNudgesTo(target string, fail bool) {
	r.t.Helper()
	marker := filepath.Join(r.dir, "fail", target)
	if !fail {
		if err := os.Remove(marker); err != nil {
			r.t.Fatalf("clear fail marker: %v", err)
		}
		return
	}
	if err := os.MkdirAll(filepath.Dir(marker), 0o755); err != nil {
		r.t.Fatalf("mkdir fail marker: %v", err)
	}
	if err := os.WriteFile(marker, nil, 0o644); err != nil {
		r.t.Fatalf("write fail marker: %v", err)
	}
}

// run runs the script once and fails the test when it exits non-zero.
func (r *nudgeOnRouteRig) run(env ...string) string {
	r.t.Helper()
	out, err := r.tryRun(env...)
	if err != nil {
		r.t.Fatalf("nudge-on-route.sh failed: %v\n%s\ngc calls:\n%s", err, out, r.log())
	}
	return out
}

// tryRun runs the script once and returns its output and exit error.
func (r *nudgeOnRouteRig) tryRun(env ...string) (string, error) {
	r.t.Helper()
	return runPackScript(r.t, nudgeOnRouteScriptPath, r.binDir, nudgeOnRouteEnvKeys,
		append([]string{"GC_PACK_STATE_DIR=" + r.stateDir}, env...))
}

func (r *nudgeOnRouteRig) log() string {
	r.t.Helper()
	data, err := os.ReadFile(r.logPath)
	if err != nil && !os.IsNotExist(err) {
		r.t.Fatalf("read gc log: %v", err)
	}
	return string(data)
}

// nudges returns the logged `gc session nudge` calls, without the "gc "
// prefix the fake adds.
func (r *nudgeOnRouteRig) nudges() []string {
	r.t.Helper()
	var out []string
	for _, line := range strings.Split(r.log(), "\n") {
		if strings.HasPrefix(line, "gc session nudge ") {
			out = append(out, strings.TrimPrefix(line, "gc "))
		}
	}
	return out
}

// wantNudges fails unless the logged nudges are exactly want, in order.
func (r *nudgeOnRouteRig) wantNudges(why string, want ...string) {
	r.t.Helper()
	got := r.nudges()
	if strings.Join(got, "\n") != strings.Join(want, "\n") {
		r.t.Fatalf("%s:\n got nudges %q\nwant nudges %q\ngc calls:\n%s", why, got, want, r.log())
	}
}

func (r *nudgeOnRouteRig) seq() string {
	r.t.Helper()
	data, err := os.ReadFile(filepath.Join(r.stateDir, "nudge-on-route-seq"))
	if err != nil {
		r.t.Fatalf("read seq mark: %v", err)
	}
	return strings.TrimSpace(string(data))
}

// nudgeOnRouteState is the shape of nudge-on-route-state.json.
type nudgeOnRouteState struct {
	Beads map[string]struct {
		Assignee string `json:"assignee"`
		RoutedTo string `json:"routed_to"`
	} `json:"beads"`
	Pending []struct {
		Bead   string `json:"bead"`
		Target string `json:"target"`
	} `json:"pending"`
}

func (r *nudgeOnRouteRig) state() nudgeOnRouteState {
	r.t.Helper()
	data, err := os.ReadFile(filepath.Join(r.stateDir, "nudge-on-route-state.json"))
	if err != nil {
		r.t.Fatalf("read state: %v", err)
	}
	var st nudgeOnRouteState
	if err := json.Unmarshal(data, &st); err != nil {
		r.t.Fatalf("parse state: %v\n%s", err, data)
	}
	return st
}

// nudge renders the call the script makes for target and its beads.
func nudge(target, beads string) string {
	return "session nudge " + target + " " + beads + " handed to you: check for assigned work --delivery queue"
}

// TestNudgeOnRouteNudgesEachHandOffOnce pins what counts as a hand-off: a
// bead's assignee or route coming to name a session, whoever wrote it, in a
// bead.updated or in the bead.created of a bead filed already handed over,
// and in both payload shapes `gc events` serves. The nudge names the bead,
// queues rather than waits, and is sent once: neither a second run over the
// same events nor one with the seq mark gone sends it again.
func TestNudgeOnRouteNudgesEachHandOffOnce(t *testing.T) {
	cases := []struct {
		name  string
		event string
		want  string
	}{
		{
			name:  "assignee written outside gc, as the cache reconcile records it",
			event: routeEvent(7, "bead.updated", "cache-reconcile", "ga-1", "open", "gascity/refinery", ""),
			want:  nudge("gascity/refinery", "ga-1"),
		},
		{
			name:  "assignee written by another session",
			event: routeEvent(7, "bead.updated", "gascity/hicks", "ga-1", "open", "gascity/refinery", ""),
			want:  nudge("gascity/refinery", "ga-1"),
		},
		{
			name:  "route to a named session",
			event: routeEvent(7, "bead.updated", "cache-local", "ga-1", "open", "", "mayor"),
			want:  nudge("mayor", "ga-1"),
		},
		{
			name:  "bead created already handed over",
			event: routeEvent(7, "bead.created", "cache-reconcile", "ga-1", "open", "gascity/ga-sit1", ""),
			want:  nudge("gascity/ga-sit1", "ga-1"),
		},
		{
			name:  "target named by session id",
			event: routeEvent(7, "bead.updated", "cache-reconcile", "ga-1", "open", "gc-s-mayor", ""),
			want:  nudge("gc-s-mayor", "ga-1"),
		},
		{
			name:  "flat payload, as events.jsonl stores it",
			event: flatEvent(t, routeEvent(7, "bead.updated", "cache-reconcile", "ga-flat", "open", "gascity/refinery", "")),
			want:  nudge("gascity/refinery", "ga-flat"),
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			r := newNudgeOnRouteRig(t, tc.event)
			r.run()
			r.wantNudges("one hand-off", tc.want)
			if got := r.seq(); got != "7" {
				t.Fatalf("seq mark = %q, want 7", got)
			}

			r.run()
			r.wantNudges("a second run over the same events", tc.want)

			// With the mark gone the run reads the hand-off again; the state
			// alone must hold the nudge back.
			if err := os.Remove(filepath.Join(r.stateDir, "nudge-on-route-seq")); err != nil {
				t.Fatalf("remove seq mark: %v", err)
			}
			r.run()
			r.wantNudges("a run with no seq mark", tc.want)
		})
	}
}

// TestNudgeOnRouteDoesNotNudgeALaterChange pins that only a hand-off nudges.
// A bead already handed over and then refreshed, claimed by its holder,
// edited or closed draws nothing more, and a closed bead leaves the state.
func TestNudgeOnRouteDoesNotNudgeALaterChange(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "gascity/hicks", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	want := nudge("gascity/refinery", "ga-1")
	r.wantNudges("the hand-off", want)

	r.setEvents(
		routeEvent(2, "bead.updated", "cache-reconcile", "ga-1", "open", "gascity/refinery", ""),
		routeEvent(3, "bead.updated", "gascity/refinery", "ga-1", "in_progress", "gascity/refinery", ""),
		routeEvent(4, "bead.updated", "human", "ga-1", "in_progress", "gascity/refinery", ""))
	r.run()
	r.wantNudges("a refresh, the holder's claim and an edit", want)
	if _, ok := r.state().Beads["ga-1"]; !ok {
		t.Fatalf("state lost ga-1 while it is still handed over: %+v", r.state())
	}

	r.setEvents(
		routeEvent(5, "bead.closed", "gascity/refinery", "ga-1", "closed", "gascity/refinery", ""),
		routeEvent(6, "bead.updated", "cache-reconcile", "ga-1", "closed", "gascity/refinery", ""))
	r.run()
	r.wantNudges("the close and an edit of the closed bead", want)
	if _, ok := r.state().Beads["ga-1"]; ok {
		t.Fatalf("state keeps closed ga-1: %+v", r.state())
	}
}

// TestNudgeOnRouteNudgesEachHandOffAgain pins "once per hand-off", not once
// per bead and target: a bead handed to A, then to B, then back to A draws
// a nudge each time, and a hand-off superseded inside one run's read reaches
// only the bead's holder at its end.
func TestNudgeOnRouteNudgesEachHandOffAgain(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	r.setEvents(routeEvent(2, "bead.updated", "human", "ga-1", "open", "mayor", ""))
	r.run()
	r.setEvents(routeEvent(3, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("A, then B, then A again",
		nudge("gascity/refinery", "ga-1"), nudge("mayor", "ga-1"), nudge("gascity/refinery", "ga-1"))

	r2 := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-2", "open", "gascity/refinery", ""),
		routeEvent(2, "bead.updated", "human", "ga-2", "open", "mayor", ""))
	r2.run()
	r2.wantNudges("a hand-off superseded within the read", nudge("mayor", "ga-2"))
}

// TestNudgeOnRouteNudgesAReturnWithinOneRead pins that a run takes its read
// event by event: a bead that someone else moves away from its holder and
// back before the next run is handed to that holder again and draws its
// nudge, the target it passed through draws none, and a later run over the
// unchanged bead sends nothing more.
func TestNudgeOnRouteNudgesAReturnWithinOneRead(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	r.setEvents(
		routeEvent(2, "bead.updated", "human", "ga-1", "open", "mayor", ""),
		routeEvent(3, "bead.updated", "cache-reconcile", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	want := []string{nudge("gascity/refinery", "ga-1"), nudge("gascity/refinery", "ga-1")}
	r.wantNudges("the hand-off, then its return inside the next read", want...)

	r.setEvents(routeEvent(4, "bead.updated", "cache-reconcile", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("a later run over the unchanged bead", want...)
}

// TestNudgeOnRouteMakesNoReadinessCheck pins that a hand-off draws its nudge
// whatever the bead's state: blocked, deferred or already in progress.
func TestNudgeOnRouteMakesNoReadinessCheck(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-b", "blocked", "gascity/refinery", ""),
		routeEvent(2, "bead.updated", "human", "ga-d", "deferred", "mayor", ""),
		routeEvent(3, "bead.updated", "human", "ga-p", "in_progress", "gascity/ga-sit1", ""))
	r.run()
	r.wantNudges("hand-offs of beads that cannot be worked yet",
		nudge("gascity/ga-sit1", "ga-p"), nudge("gascity/refinery", "ga-b"), nudge("mayor", "ga-d"))
}

// TestNudgeOnRouteNudgesOnlySessions pins who a hand-off reaches. A route to
// a pool names no session, so none of the pool's members is nudged, and the
// member's claim is its own write. A bead assigned to one member by someone
// else nudges that member. A program session with no provider, a person and
// a session that does not exist are not nudged.
func TestNudgeOnRouteNudgesOnlySessions(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.created", "cache-reconcile", "ga-pool", "open", "", "gascity/polecat-codex"),
		routeEvent(2, "bead.updated", "gascity/hicks", "ga-pool", "in_progress", "gascity/hicks", "gascity/polecat-codex"),
		routeEvent(3, "bead.created", "cache-local", "ga-pool2", "open", "", "gascity/polecat"),
		routeEvent(4, "bead.updated", "gc-s-p1", "ga-pool2", "in_progress", "gc-s-p1", "gascity/polecat"),
		routeEvent(5, "bead.updated", "human", "ga-member", "open", "polecat-gc-s-p1", ""),
		routeEvent(6, "bead.created", "cache-reconcile", "ga-ctl", "open", "", "gascity/core.control-dispatcher"),
		routeEvent(7, "bead.created", "cache-reconcile", "ga-person", "open", "human", ""),
		routeEvent(8, "bead.updated", "human", "ga-gone", "open", "gascity/no-such-session", ""))
	out := r.run()
	r.wantNudges("only the bead assigned to one member", nudge("polecat-gc-s-p1", "ga-member"))
	if strings.Contains(r.log(), "--template") {
		t.Fatalf("the order must not list a pool's members; gc calls:\n%s", r.log())
	}
	if len(r.state().Pending) != 0 {
		t.Fatalf("pending = %+v, want none: every skipped hand-off is dropped", r.state().Pending)
	}
	if !strings.Contains(out, "sent 1 nudge(s)") {
		t.Fatalf("summary does not report the run:\n%s", out)
	}
}

// TestNudgeOnRouteSkipsTheHoldersOwnWrite pins that a session that wrote one
// of the bead's events showing itself as the holder is not nudged, whatever
// name it wrote under: its own claim, or a bead it filed assigned to itself.
func TestNudgeOnRouteSkipsTheHoldersOwnWrite(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		// A claim written under the session's id, of a bead routed to its alias.
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "", "gascity/ga-sit1"),
		routeEvent(2, "bead.updated", "gc-s-sit", "ga-1", "in_progress", "gc-s-sit", "gascity/ga-sit1"),
		// A bead filed assigned to the filer itself.
		routeEvent(3, "bead.created", "mayor", "ga-2", "open", "mayor", ""),
		// A hand-off written by someone else, then claimed by its holder.
		routeEvent(4, "bead.updated", "cache-reconcile", "ga-3", "open", "gascity/refinery", ""),
		routeEvent(5, "bead.updated", "gascity/refinery", "ga-3", "in_progress", "gascity/refinery", ""),
		// The holder wrote to the bead before it was handed to it.
		routeEvent(6, "bead.updated", "gascity/refinery", "ga-4", "open", "", ""),
		routeEvent(7, "bead.updated", "human", "ga-4", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("only the hand-off its holder did not write", nudge("gascity/refinery", "ga-4"))
}

// TestNudgeOnRouteCountsOnlyTheHandOffsOwnWrites pins which writes make a
// hand-off its holder's own: the one that handed the bead over and each
// later one while the holder keeps it. A write the holder made before
// someone else handed the bead to it again, such as its own earlier claim
// or its close of the bead, does not hide that hand-off. A hand-off still
// pending after a failed nudge is carried into the next read the same way:
// its holder's own write there ends it, and so does the bead leaving the
// holder, even when the holder takes it back itself.
func TestNudgeOnRouteCountsOnlyTheHandOffsOwnWrites(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		// A bead its holder took itself, moved away and back by someone else.
		routeEvent(1, "bead.updated", "mayor", "ga-1", "open", "mayor", ""),
		routeEvent(2, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""),
		routeEvent(3, "bead.updated", "human", "ga-1", "open", "mayor", ""),
		// A bead its holder closed, reopened by someone else.
		routeEvent(4, "bead.closed", "gascity/refinery", "ga-2", "closed", "gascity/refinery", ""),
		routeEvent(5, "bead.updated", "human", "ga-2", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("the hand-offs someone else wrote",
		nudge("gascity/refinery", "ga-2"), nudge("mayor", "ga-1"))

	r2 := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "mayor", ""),
		routeEvent(2, "bead.updated", "human", "ga-2", "open", "mayor", ""))
	r2.failNudgesTo("mayor", true)
	r2.run()
	r2.failNudgesTo("mayor", false)
	r2.setEvents(
		routeEvent(3, "bead.updated", "mayor", "ga-1", "in_progress", "mayor", ""),
		routeEvent(4, "bead.updated", "human", "ga-2", "open", "gascity/refinery", ""),
		routeEvent(5, "bead.updated", "mayor", "ga-2", "open", "mayor", ""))
	r2.run()
	r2.wantNudges("only the nudge that failed", nudge("mayor", "ga-1, ga-2"))
	if p := r2.state().Pending; len(p) != 0 {
		t.Fatalf("pending = %+v, want none: the holder wrote to both beads itself", p)
	}
}

// TestNudgeOnRouteCountsAHolderAsItsSession pins that a holder is the session
// its name belongs to. A bead moving from one of a session's names to
// another is no hand-off, inside one read or across two: here the session
// claims under its id a bead routed to its name, and the claim reaches the
// read as the cache's write. A hand-off still pending after a failed nudge
// goes on through such a move and is retried.
func TestNudgeOnRouteCountsAHolderAsItsSession(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "", "polecat-gc-s-p1"))
	r.run()
	r.setEvents(routeEvent(2, "bead.updated", "cache-reconcile", "ga-1", "in_progress", "gc-s-p1", "polecat-gc-s-p1"))
	r.run()
	r.wantNudges("a claim under the session's id in the next read", nudge("polecat-gc-s-p1", "ga-1"))

	r2 := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "", "polecat-gc-s-p1"),
		routeEvent(2, "bead.updated", "cache-reconcile", "ga-1", "in_progress", "gc-s-p1", "polecat-gc-s-p1"))
	r2.run()
	r2.wantNudges("a claim under the session's id in the same read", nudge("polecat-gc-s-p1", "ga-1"))

	r3 := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "", "polecat-gc-s-p1"))
	r3.failNudgesTo("polecat-gc-s-p1", true)
	r3.run()
	r3.failNudgesTo("polecat-gc-s-p1", false)
	r3.setEvents(routeEvent(2, "bead.updated", "cache-reconcile", "ga-1", "open", "gc-s-p1", ""))
	r3.run()
	r3.wantNudges("the failed nudge retried after the move to the session's id",
		nudge("polecat-gc-s-p1", "ga-1"), nudge("polecat-gc-s-p1", "ga-1"))
}

// TestNudgeOnRouteNudgesEachTargetOncePerRun pins one nudge per target per
// run, naming every bead handed to it in that run.
func TestNudgeOnRouteNudgesEachTargetOncePerRun(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.created", "cache-reconcile", "ga-a", "open", "", "mayor"),
		routeEvent(2, "bead.created", "cache-reconcile", "ga-b", "open", "", "mayor"),
		routeEvent(3, "bead.updated", "human", "ga-c", "open", "mayor", ""),
		routeEvent(4, "bead.updated", "human", "ga-d", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("one nudge per target",
		nudge("gascity/refinery", "ga-d"), nudge("mayor", "ga-a, ga-b, ga-c"))
}

// TestNudgeOnRouteUsesNonBlockingDelivery pins that every nudge asks for
// queue delivery, which never waits for a busy session to reach an idle
// boundary: the fake refuses any other mode as a wait-idle nudge to a busy
// session would block, and the run must still finish and move its mark.
func TestNudgeOnRouteUsesNonBlockingDelivery(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""),
		routeEvent(2, "bead.updated", "human", "ga-2", "open", "polecat-gc-s-p1", ""))
	r.run("FAKE_NUDGE_REQUIRES_QUEUE=1")
	r.wantNudges("queue delivery to a named session and a pool member",
		nudge("gascity/refinery", "ga-1"), nudge("polecat-gc-s-p1", "ga-2"))
	if len(r.state().Pending) != 0 {
		t.Fatalf("pending = %+v, want none after queued nudges", r.state().Pending)
	}
	if got := r.seq(); got != "2" {
		t.Fatalf("seq mark = %q, want 2", got)
	}
}

// TestNudgeOnRouteKilledRunKeepsProgress pins the order's behavior under the
// controller's order timeout. The run saves its hand-offs before it moves
// the mark and saves again after each target's nudge, so a run killed
// partway through keeps what it did: the next run nudges only the targets
// still pending, once each, and reads no event again.
func TestNudgeOnRouteKilledRunKeepsProgress(t *testing.T) {
	var events []string
	for i, target := range []string{"gascity/ga-sit1", "gascity/refinery", "mayor", "polecat-gc-s-p1"} {
		events = append(events, routeEvent(i+1, "bead.updated", "human", fmt.Sprintf("ga-%d", i+1), "open", target, ""))
	}
	r := newNudgeOnRouteRig(t, events...)

	// The third nudge kills the script; the fake logs the call first.
	if _, err := r.tryRun("FAKE_NUDGE_KILLS_SCRIPT_AT_CALL=3"); err == nil {
		t.Fatal("first run exited cleanly, want it killed at its third nudge")
	}
	if got := r.seq(); got != "4" {
		t.Fatalf("seq mark after the killed run = %q, want 4: the hand-offs were saved before the nudges", got)
	}
	var pending []string
	for _, p := range r.state().Pending {
		pending = append(pending, p.Bead+">"+p.Target)
	}
	if strings.Join(pending, " ") != "ga-3>mayor ga-4>polecat-gc-s-p1" {
		t.Fatalf("pending after the killed run = %q, want the two targets not yet nudged", pending)
	}

	r.run()
	r.wantNudges("two before the kill, the killed one again, then the last",
		nudge("gascity/ga-sit1", "ga-1"), nudge("gascity/refinery", "ga-2"), nudge("mayor", "ga-3"),
		nudge("mayor", "ga-3"), nudge("polecat-gc-s-p1", "ga-4"))
	if len(r.state().Pending) != 0 {
		t.Fatalf("pending = %+v, want none", r.state().Pending)
	}
}

// TestNudgeOnRouteFailedNudgeStaysPending pins what a failed nudge costs: it
// is reported as a partial run and retried next run, until its bead is
// handed elsewhere.
func TestNudgeOnRouteFailedNudgeStaysPending(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "mayor", ""),
		routeEvent(2, "bead.updated", "human", "ga-2", "open", "gascity/refinery", ""))
	r.failNudgesTo("mayor", true)
	outcome := filepath.Join(r.dir, "outcome.json")
	r.run("GC_ORDER_OUTCOME_FILE=" + outcome)
	data, err := os.ReadFile(outcome)
	if err != nil || !strings.Contains(string(data), `"outcome":"partial"`) || !strings.Contains(string(data), `"scope":"mayor"`) {
		t.Fatalf("outcome = %q (%v), want a partial run naming mayor", data, err)
	}
	if p := r.state().Pending; len(p) != 1 || p[0].Bead != "ga-1" || p[0].Target != "mayor" {
		t.Fatalf("pending = %+v, want ga-1 for mayor", p)
	}

	r.failNudgesTo("mayor", false)
	r.run()
	r.wantNudges("the failed nudge retried next run",
		nudge("gascity/refinery", "ga-2"), nudge("mayor", "ga-1"), nudge("mayor", "ga-1"))

	r2 := newNudgeOnRouteRig(t, routeEvent(1, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""))
	r2.failNudgesTo("gascity/refinery", true)
	r2.run()
	r2.setEvents(routeEvent(2, "bead.updated", "human", "ga-1", "open", "mayor", ""))
	r2.failNudgesTo("gascity/refinery", false)
	r2.run()
	r2.wantNudges("a pending hand-off dropped once the bead moved on",
		nudge("gascity/refinery", "ga-1"), nudge("mayor", "ga-1"))
}

// TestNudgeOnRouteSessionListFailureMovesNothing pins that a run that cannot
// list the city's sessions nudges nothing, says so, and moves nothing: it
// writes no mark, so the next run reads the same events again.
func TestNudgeOnRouteSessionListFailureMovesNothing(t *testing.T) {
	r := newNudgeOnRouteRig(t, routeEvent(1, "bead.updated", "human", "ga-1", "open", "mayor", ""))
	outcome := filepath.Join(r.dir, "outcome.json")
	r.run("FAKE_SESSION_LIST_FAILS=1", "GC_ORDER_OUTCOME_FILE="+outcome)
	r.wantNudges("no nudge without a session list")
	if data, err := os.ReadFile(outcome); err != nil || !strings.Contains(string(data), `"outcome":"partial"`) {
		t.Fatalf("outcome = %q (%v), want a partial run", data, err)
	}
	if _, err := os.Stat(filepath.Join(r.stateDir, "nudge-on-route-seq")); !os.IsNotExist(err) {
		t.Fatalf("a run that could not list sessions wrote a seq mark (stat: %v)", err)
	}
	r.run()
	r.wantNudges("the hand-off nudged once the list answers", nudge("mayor", "ga-1"))
}

// TestNudgeOnRouteSkipsMail pins that a mail draws no nudge, whoever sent it
// and whoever it is addressed to, in either payload shape: a session's own
// context-cycle mail, which the cache writes under its own actor, and a mail
// one session sends another. A bead assigned in the same read still draws
// its one nudge, and no mail is kept in the state.
func TestNudgeOnRouteSkipsMail(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		mailEvent(1, "bead.created", "ga-m1", "gascity/ga-sit1", "gascity/ga-sit1"),
		mailEvent(2, "bead.created", "ga-m2", "mayor", "gascity/refinery"),
		flatEvent(t, mailEvent(3, "bead.created", "ga-m3", "gascity/refinery", "human")),
		mailEvent(4, "bead.updated", "ga-m2", "mayor", "gascity/refinery"),
		routeEvent(5, "bead.updated", "human", "ga-1", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("only the assigned task", nudge("gascity/refinery", "ga-1"))
	for _, id := range []string{"ga-m1", "ga-m2", "ga-m3"} {
		if _, ok := r.state().Beads[id]; ok {
			t.Fatalf("state keeps mail %s: %+v", id, r.state().Beads)
		}
	}
}

// TestNudgeOnRouteDropsMailAnEarlierRunKept pins the upgrade from a state an
// earlier version wrote, which kept a mail as handed over and could hold its
// nudge pending after a failed send. The mail's next event ends the pending
// hand-off without a nudge and drops the mail from the state.
func TestNudgeOnRouteDropsMailAnEarlierRunKept(t *testing.T) {
	r := newNudgeOnRouteRig(t, mailEvent(6, "bead.updated", "ga-m1", "mayor", "gascity/refinery"))
	if err := os.MkdirAll(r.stateDir, 0o755); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	for name, body := range map[string]string{
		"nudge-on-route-state.json": `{"beads":{"ga-m1":{"assignee":"mayor","routed_to":""}},"pending":[{"bead":"ga-m1","target":"mayor","seq":4,"writers":["cache-reconcile"]}]}`,
		"nudge-on-route-seq":        "5",
	} {
		if err := os.WriteFile(filepath.Join(r.stateDir, name), []byte(body+"\n"), 0o644); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}
	r.run()
	r.wantNudges("a mail an earlier run kept pending")
	st := r.state()
	if _, ok := st.Beads["ga-m1"]; ok || len(st.Pending) != 0 {
		t.Fatalf("state = %+v, want the mail gone from beads and pending", st)
	}
}

// TestNudgeOnRouteIgnoresUnroutedBeads keeps a bead with no assignee and no
// route, in either payload shape, from reaching the session list or a nudge.
func TestNudgeOnRouteIgnoresUnroutedBeads(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		`{"seq":1,"type":"bead.updated","payload":{"bead":{"id":"ga-a","status":"open","metadata":{}}}}`,
		`{"seq":2,"type":"bead.updated","payload":{"bead":{"id":"ga-b","status":"open","assignee":null,"metadata":{"gc.routed_to":""}}}}`,
		`{"seq":3,"type":"bead.updated","payload":{"id":"ga-c","status":"open"}}`,
		`{"seq":4,"type":"bead.updated","payload":{"id":"ga-d","status":"open","metadata":{"gc.routed_to":""}}}`)
	r.run()
	r.wantNudges("no target, no nudge")
	if strings.Contains(r.log(), "session list") {
		t.Fatalf("a run with nothing handed over must not list sessions; gc calls:\n%s", r.log())
	}
}

// TestNudgeOnRouteParsesEachLineOnItsOwn pins that a line of the read that
// does not parse (a torn write in events.jsonl) or carries a payload that is
// not a bead drops only itself.
func TestNudgeOnRouteParsesEachLineOnItsOwn(t *testing.T) {
	r := newNudgeOnRouteRig(t,
		routeEvent(1, "bead.updated", "human", "ga-1", "open", "mayor", ""),
		`{"seq":2,"type":"bead.updated","payload":{"bead":{"id":"ga-torn`,
		`{"seq":3,"type":"bead.updated","payload":"not a bead"}`,
		routeEvent(4, "bead.updated", "human", "ga-4", "open", "gascity/refinery", ""))
	r.run()
	r.wantNudges("both whole lines", nudge("gascity/refinery", "ga-4"), nudge("mayor", "ga-1"))
}

// TestNudgeOnRouteSeqCut pins the persisted high-water seq cut: a run never
// re-reads events at or below the previous run's mark, non-bead events are
// ignored, and a mark above the event log's head (log reset or rebuilt) is
// reset, declared as a partial run, rather than silencing the order until
// seq catches up.
func TestNudgeOnRouteSeqCut(t *testing.T) {
	seed := func(r *nudgeOnRouteRig, mark string) {
		t.Helper()
		if err := os.MkdirAll(r.stateDir, 0o755); err != nil {
			t.Fatalf("mkdir state: %v", err)
		}
		if err := os.WriteFile(filepath.Join(r.stateDir, "nudge-on-route-seq"), []byte(mark+"\n"), 0o644); err != nil {
			t.Fatalf("seed seq: %v", err)
		}
	}

	t.Run("hand-off at or below the persisted mark is skipped", func(t *testing.T) {
		// The unrouted seq 10 keeps the log head at the mark, so this is the
		// seq cut and not the backwards-seq reset.
		r := newNudgeOnRouteRig(t,
			routeEvent(7, "bead.updated", "human", "ga-old", "open", "mayor", ""),
			routeEvent(10, "bead.updated", "human", "ga-x", "open", "", ""))
		seed(r, "10")
		r.run()
		r.wantNudges("seq 7 <= mark 10")
	})

	t.Run("non-bead event with a hand-off-shaped payload is ignored", func(t *testing.T) {
		r := newNudgeOnRouteRig(t,
			strings.Replace(routeEvent(3, "bead.updated", "human", "ga-s", "open", "mayor", ""),
				`"type":"bead.updated"`, `"type":"session.started"`, 1))
		r.run()
		r.wantNudges("a session.started event")
		if got := r.seq(); got != "3" {
			t.Fatalf("seq mark = %q, want 3: the mark moves past every event read", got)
		}
	})

	t.Run("mark above the log head is reset", func(t *testing.T) {
		r := newNudgeOnRouteRig(t, routeEvent(3, "bead.updated", "human", "ga-r", "open", "mayor", ""))
		seed(r, "1000")
		outcome := filepath.Join(r.dir, "outcome.json")
		r.run("GC_ORDER_OUTCOME_FILE=" + outcome)
		r.wantNudges("the hand-off after the reset", nudge("mayor", "ga-r"))
		if got := r.seq(); got != "3" {
			t.Fatalf("seq mark = %q, want 3 after reset", got)
		}
		if data, err := os.ReadFile(outcome); err != nil || !strings.Contains(string(data), "went backwards") {
			t.Fatalf("outcome = %q (%v), want the reset declared", data, err)
		}
	})
}

// TestNudgeOnRouteCatchesUpPastTheFastWindow pins the two windows. A run
// with a mark reads the fast window; when that read does not reach back to
// the mark it re-reads the catch-up window, and a catch-up read that still
// starts above the mark is declared as a partial run and evaluated anyway.
// The first run, with no mark, reads only the catch-up window.
func TestNudgeOnRouteCatchesUpPastTheFastWindow(t *testing.T) {
	writeFast := func(r *nudgeOnRouteRig, events ...string) {
		t.Helper()
		fast := filepath.Join(r.dir, "fast.jsonl")
		if err := os.WriteFile(fast, []byte(strings.Join(events, "\n")+"\n"), 0o644); err != nil {
			t.Fatalf("write fast events: %v", err)
		}
		r.writeFake(fast)
	}

	t.Run("first run reads the catch-up window only", func(t *testing.T) {
		r := newNudgeOnRouteRig(t, routeEvent(5, "bead.updated", "human", "ga-1", "open", "mayor", ""))
		r.run()
		if !strings.Contains(r.log(), "gc events --since 1h") || strings.Contains(r.log(), "--since 2m") {
			t.Fatalf("the first run must read GC_NUDGE_ON_ROUTE_MAX_LOOKBACK (1h) only; gc calls:\n%s", r.log())
		}
		r.wantNudges("the hand-off", nudge("mayor", "ga-1"))
	})

	t.Run("a fast read that misses the mark catches up", func(t *testing.T) {
		r := newNudgeOnRouteRig(t,
			routeEvent(5, "bead.updated", "human", "ga-1", "open", "mayor", ""),
			routeEvent(6, "bead.updated", "human", "ga-2", "open", "gascity/refinery", ""),
			routeEvent(7, "bead.updated", "human", "ga-3", "open", "", ""))
		r.run()
		r.setEvents(
			routeEvent(8, "bead.updated", "human", "ga-4", "open", "gascity/ga-sit1", ""),
			routeEvent(9, "bead.updated", "human", "ga-5", "open", "gascity/refinery", ""),
			routeEvent(10, "bead.updated", "human", "ga-6", "open", "", ""))
		writeFast(r, routeEvent(10, "bead.updated", "human", "ga-6", "open", "", ""))
		r.run()
		r.wantNudges("seqs 8 and 9 come only from the catch-up read",
			nudge("gascity/refinery", "ga-2"), nudge("mayor", "ga-1"),
			nudge("gascity/ga-sit1", "ga-4"), nudge("gascity/refinery", "ga-5"))
		if !strings.Contains(r.log(), "gc events --since 2m") {
			t.Fatalf("a run with a mark must read the fast window first; gc calls:\n%s", r.log())
		}
	})

	t.Run("a catch-up read above the mark is declared partial", func(t *testing.T) {
		r := newNudgeOnRouteRig(t, routeEvent(20, "bead.updated", "human", "ga-1", "open", "mayor", ""))
		if err := os.MkdirAll(r.stateDir, 0o755); err != nil {
			t.Fatalf("mkdir state: %v", err)
		}
		if err := os.WriteFile(filepath.Join(r.stateDir, "nudge-on-route-seq"), []byte("10\n"), 0o644); err != nil {
			t.Fatalf("seed seq: %v", err)
		}
		outcome := filepath.Join(r.dir, "outcome.json")
		r.run("GC_ORDER_OUTCOME_FILE=" + outcome)
		r.wantNudges("the events read are still evaluated", nudge("mayor", "ga-1"))
		if data, err := os.ReadFile(outcome); err != nil || !strings.Contains(string(data), "catch-up read starts at seq 20 above mark 10") {
			t.Fatalf("outcome = %q (%v), want the gap declared", data, err)
		}
	})
}

// TestNudgeOnRouteKeepsAHandedOverBeadUntilItCloses pins that the state
// keeps a handed-over bead for as long as it stays open and handed over,
// however many runs pass it by: a later change to it, after any silence, is
// no hand-off.
func TestNudgeOnRouteKeepsAHandedOverBeadUntilItCloses(t *testing.T) {
	r := newNudgeOnRouteRig(t, routeEvent(6, "bead.updated", "human", "ga-other", "open", "", ""))
	if err := os.MkdirAll(r.stateDir, 0o755); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	for name, body := range map[string]string{
		"nudge-on-route-state.json": `{"beads":{"ga-1":{"assignee":"","routed_to":"mayor"}},"pending":[]}`,
		"nudge-on-route-seq":        "5",
	} {
		if err := os.WriteFile(filepath.Join(r.stateDir, name), []byte(body+"\n"), 0o644); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}
	r.run()
	r.setEvents(routeEvent(7, "bead.updated", "cache-reconcile", "ga-1", "open", "", "mayor"))
	r.run()
	r.wantNudges("a later change to a bead that runs over other beads passed by")
	if _, ok := r.state().Beads["ga-1"]; !ok {
		t.Fatalf("state lost ga-1 while it is still handed over: %+v", r.state().Beads)
	}
}

// TestNudgeOnRouteReadsAnEarlierStateFileAsEmpty pins the upgrade from the
// earlier dedup file, an object mapping "<bead>|<routed_to>" to the time the
// pair was last seen (its shape sampled from a live city, names replaced).
// The run reads it as an empty state: it does not fail, treats each bead its
// read shows handed over as a new hand-off, and writes the file back in the
// current shape.
func TestNudgeOnRouteReadsAnEarlierStateFileAsEmpty(t *testing.T) {
	r := newNudgeOnRouteRig(t, routeEvent(6, "bead.updated", "cache-reconcile", "ga-2", "open", "mayor", ""))
	if err := os.MkdirAll(r.stateDir, 0o755); err != nil {
		t.Fatalf("mkdir state: %v", err)
	}
	for name, body := range map[string]string{
		"nudge-on-route-state.json": `{"ga-1|gascity/polecat":"2026-12-14T06:16:59Z","ga-2|mayor":"2026-12-14T06:12:17Z"}`,
		"nudge-on-route-seq":        "5",
	} {
		if err := os.WriteFile(filepath.Join(r.stateDir, name), []byte(body+"\n"), 0o644); err != nil {
			t.Fatalf("seed %s: %v", name, err)
		}
	}
	r.run()
	r.wantNudges("a hand-off the earlier file recorded", nudge("mayor", "ga-2"))
	data, err := os.ReadFile(filepath.Join(r.stateDir, "nudge-on-route-state.json"))
	if err != nil {
		t.Fatalf("read state: %v", err)
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal(data, &top); err != nil {
		t.Fatalf("parse state: %v\n%s", err, data)
	}
	if len(top) != 2 || top["beads"] == nil || top["pending"] == nil {
		t.Fatalf("state = %s, want only beads and pending", data)
	}
	if _, ok := r.state().Beads["ga-2"]; !ok {
		t.Fatalf("state lost ga-2: %s", data)
	}
}

// TestNudgeOnRouteSaysWhyAReduceFailed pins that a run whose reduce fails
// exits non-zero with jq's own reason in its output and moves no mark. A
// state path the run cannot read as a file fails every run that way, and
// whoever reads the order's failure needs the reason.
func TestNudgeOnRouteSaysWhyAReduceFailed(t *testing.T) {
	r := newNudgeOnRouteRig(t, routeEvent(1, "bead.updated", "human", "ga-1", "open", "mayor", ""))
	if err := os.MkdirAll(filepath.Join(r.stateDir, "nudge-on-route-state.json"), 0o755); err != nil {
		t.Fatalf("make the state path a directory: %v", err)
	}
	out, err := r.tryRun()
	if err == nil {
		t.Fatalf("a run whose state path is a directory succeeded:\n%s", out)
	}
	if !strings.Contains(out, "jq: ") || !strings.Contains(out, "the mark stays at 0") {
		t.Fatalf("output does not give jq's reason and the mark it kept:\n%s", out)
	}
	r.wantNudges("a run whose reduce failed")
	if _, err := os.Stat(filepath.Join(r.stateDir, "nudge-on-route-seq")); !os.IsNotExist(err) {
		t.Fatalf("a failed run wrote a seq mark (stat: %v)", err)
	}
}
