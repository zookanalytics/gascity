//go:build integration && unix

package integration

import (
	"bytes"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/citylayout"
	"github.com/gastownhall/gascity/test/tmuxtest"
)

type graphBead struct {
	ID        string         `json:"id"`
	Title     string         `json:"title"`
	Ref       string         `json:"ref"`
	Status    string         `json:"status"`
	Type      string         `json:"type"`
	IssueType string         `json:"issue_type"`
	Metadata  map[string]any `json:"metadata"`
}

type graphConvoyCreateResult struct {
	ConvoyID string `json:"convoy_id"`
}

func beadType(bead graphBead) string {
	if bead.Type != "" {
		return bead.Type
	}
	return bead.IssueType
}

func metaValue(bead graphBead, key string) string {
	if bead.Metadata == nil {
		return ""
	}
	raw, ok := bead.Metadata[key]
	if !ok || raw == nil {
		return ""
	}
	switch v := raw.(type) {
	case string:
		return v
	case bool:
		return strconv.FormatBool(v)
	case float64:
		return strconv.FormatFloat(v, 'f', -1, 64)
	default:
		return fmt.Sprint(v)
	}
}

func TestGraphWorkflowSuccessPath(t *testing.T) {
	cityDir := setupGraphWorkflowCity(t, "success")
	convoyID, workflowID := startScopedWorkflow(t, cityDir)

	workflow := waitForWorkflowBeadClosed(t, cityDir, workflowID, workflowID)
	if got := metaValue(workflow, "gc.outcome"); got != "pass" {
		t.Fatalf("workflow outcome = %q, want pass", got)
	}

	body := mustFindWorkflowBeadByRefSuffix(t, cityDir, workflowID, ".body")
	if got := metaValue(body, "gc.outcome"); got != "pass" {
		t.Fatalf("body outcome = %q, want pass", got)
	}

	waitForWorkflowTeardown(t, cityDir, workflowID)
	convoy := showBead(t, cityDir, convoyID)
	if got := metaValue(convoy, "work_dir"); got != "" {
		t.Fatalf("convoy work_dir = %q, want unset after cleanup", got)
	}
	if got := metaValue(convoy, "submitted"); got != "true" {
		t.Fatalf("convoy submitted = %q, want true", got)
	}

	worktreePath := filepath.Join(cityDir, "worktrees", convoyID)
	if _, err := os.Stat(worktreePath); !os.IsNotExist(err) {
		t.Fatalf("worktree path %s should be removed, stat err=%v", worktreePath, err)
	}

	report := readWorkflowReport(t, cityDir)
	for _, suffix := range []string{
		".load-context",
		".workspace-setup",
		".preflight-tests",
		".implement",
		".self-review",
		".submit",
		".cleanup-worktree",
	} {
		if !strings.Contains(report, suffix) {
			t.Fatalf("report missing %s:\n%s", suffix, report)
		}
	}

	assertControlDispatcherLane(t, cityDir)
}

func TestGraphWorkflowFailureRunsCleanup(t *testing.T) {
	cityDir := setupGraphWorkflowCity(t, "fail-preflight")
	convoyID, workflowID := startScopedWorkflow(t, cityDir)

	workflow := waitForWorkflowBeadClosed(t, cityDir, workflowID, workflowID)
	if got := metaValue(workflow, "gc.outcome"); got != "fail" {
		t.Fatalf("workflow outcome = %q, want fail", got)
	}

	body := mustFindWorkflowBeadByRefSuffix(t, cityDir, workflowID, ".body")
	if got := metaValue(body, "gc.outcome"); got != "fail" {
		t.Fatalf("body outcome = %q, want fail", got)
	}

	waitForWorkflowTeardown(t, cityDir, workflowID)
	convoy := showBead(t, cityDir, convoyID)
	if got := metaValue(convoy, "work_dir"); got != "" {
		t.Fatalf("convoy work_dir = %q, want unset after cleanup", got)
	}
	if got := metaValue(convoy, "submitted"); got != "" {
		t.Fatalf("convoy submitted = %q, want unset on failed workflow", got)
	}

	for _, suffix := range []string{".implement", ".self-review", ".submit"} {
		bead := mustFindWorkflowBeadByRefSuffix(t, cityDir, workflowID, suffix)
		if bead.Status != "closed" {
			t.Fatalf("%s status = %q, want closed", suffix, bead.Status)
		}
		if got := metaValue(bead, "gc.outcome"); got != "skipped" {
			t.Fatalf("%s outcome = %q, want skipped", suffix, got)
		}
	}

	report := readWorkflowReport(t, cityDir)
	for _, suffix := range []string{".load-context", ".workspace-setup", ".preflight-tests", ".cleanup-worktree"} {
		if !strings.Contains(report, suffix) {
			t.Fatalf("report missing %s:\n%s", suffix, report)
		}
	}
	for _, suffix := range []string{".implement", ".self-review", ".submit"} {
		if strings.Contains(report, suffix) {
			t.Fatalf("report should not include %s after abort:\n%s", suffix, report)
		}
	}

	assertControlDispatcherLane(t, cityDir)
}

// waitForWorkflowTeardown waits for the workflow's cleanup-worktree step to
// close. Teardown is post-settlement by contract (internal/formula/graph.go
// keeps it out of the finalizer's sinks): workflow-finalize closes the root
// first and only then does the teardown tail run, so the root closing says
// nothing yet about the worktree or the convoy's work_dir. The cleanup
// assertions that follow read state the teardown writes, so they wait for it
// explicitly instead of racing it.
func waitForWorkflowTeardown(t *testing.T, cityDir, workflowID string) {
	t.Helper()
	cleanup := mustFindWorkflowBeadByRefSuffix(t, cityDir, workflowID, ".cleanup-worktree")
	waitForWorkflowBeadClosed(t, cityDir, workflowID, cleanup.ID)
}

func assertControlDispatcherLane(t *testing.T, cityDir string) {
	t.Helper()

	tracePaths := []string{
		citylayout.ControlDispatcherTraceDefaultPath(cityDir),
		citylayout.ControlDispatcherTraceDefaultPathFor(cityDir, "core.control-dispatcher"),
	}
	var traces []string
	foundControlTrace := false
	for _, path := range tracePaths {
		trace := readOptionalFile(path)
		if strings.Contains(trace, "serve process bead=") {
			foundControlTrace = true
			break
		}
		traces = append(traces, fmt.Sprintf("%s:\n%s", path, trace))
	}
	if !foundControlTrace {
		t.Fatalf("control-dispatcher trace missing processed control bead evidence:\n%s", strings.Join(traces, "\n\n"))
	}

	workerTrace := readOptionalFile(filepath.Join(cityDir, "graph-workflow-trace.log"))
	if strings.Contains(workerTrace, "unexpected-control") {
		t.Fatalf("worker should not receive control beads:\n%s", workerTrace)
	}
}

func setupGraphWorkflowCity(t *testing.T, mode string) string {
	t.Helper()
	env := newIsolatedCommandEnv(t, true)

	var cityName string
	if usingSubprocess() {
		cityName = uniqueCityName()
	} else {
		cityName = tmuxtest.NewGuard(t).CityName()
	}
	cityDir := filepath.Join(t.TempDir(), cityName)

	startCommand := "GC_GRAPH_MODE=" + mode + " bash " + agentScript("graph-dispatch.sh")
	cityToml := fmt.Sprintf(
		"[workspace]\nname = %q\n\n[session]\nprovider = \"subprocess\"\n\n[daemon]\nformula_v2 = true\npatrol_interval = \"100ms\"\n\n[[agent]]\nname = \"worker\"\nmax_active_sessions = 1\nstart_command = %q\n\n[[named_session]]\ntemplate = \"worker\"\nmode = \"always\"\n",
		cityName, startCommand,
	)
	configPath := filepath.Join(t.TempDir(), "graph-workflow.toml")
	if err := os.WriteFile(configPath, []byte(cityToml), 0o644); err != nil {
		t.Fatalf("writing graph workflow config: %v", err)
	}

	out, err := runGCDoltWithEnv(env, "", "init", "--skip-provider-readiness", "--file", configPath, cityDir)
	if err != nil {
		t.Fatalf("gc init --file failed: %v\noutput: %s", err, out)
	}
	registerCityCommandEnv(cityDir, env)
	t.Cleanup(func() {
		unregisterCityCommandEnv(cityDir)
		runGCDoltWithEnv(env, "", "stop", cityDir)                //nolint:errcheck // best-effort cleanup
		runGCDoltWithEnv(env, "", "supervisor", "stop", "--wait") //nolint:errcheck // best-effort cleanup
		deadline := time.Now().Add(10 * time.Second)
		for time.Now().Before(deadline) {
			cleanupTestCityDir(cityDir)
			if _, err := os.Stat(cityDir); os.IsNotExist(err) {
				return
			}
			time.Sleep(100 * time.Millisecond)
		}
		beadsEntries, _ := os.ReadDir(filepath.Join(cityDir, ".beads"))
		t.Fatalf("graph workflow city cleanup did not quiesce; .beads entries=%v", beadsEntries)
	})

	return cityDir
}

func startScopedWorkflow(t *testing.T, cityDir string) (string, string) {
	t.Helper()

	out, err := bdDolt(cityDir, "create", "--json", "Run built-in scoped workflow part one")
	if err != nil {
		t.Fatalf("bd create failed: %v\noutput: %s", err, out)
	}
	var first graphBead
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &first); err != nil {
		t.Fatalf("unmarshal first issue: %v\njson: %s", err, out)
	}
	if first.ID == "" {
		t.Fatalf("bd create returned empty first issue id\njson: %s", out)
	}

	out, err = bdDolt(cityDir, "create", "--json", "Run built-in scoped workflow part two")
	if err != nil {
		t.Fatalf("bd create failed: %v\noutput: %s", err, out)
	}
	var second graphBead
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &second); err != nil {
		t.Fatalf("unmarshal second issue: %v\njson: %s", err, out)
	}
	if second.ID == "" {
		t.Fatalf("bd create returned empty second issue id\njson: %s", out)
	}

	out, err = gcDolt(cityDir, "convoy", "create", "Run built-in scoped workflow", first.ID, second.ID, "--json")
	if err != nil {
		t.Fatalf("gc convoy create failed: %v\noutput: %s", err, out)
	}
	var created graphConvoyCreateResult
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &created); err != nil {
		t.Fatalf("unmarshal created convoy: %v\njson: %s", err, out)
	}
	convoyID := created.ConvoyID
	if convoyID == "" {
		t.Fatalf("gc convoy create returned empty convoy id\njson: %s", out)
	}

	out, err = gcDolt(cityDir, "sling", "worker", convoyID, "--on=mol-scoped-work")
	if err != nil {
		t.Fatalf("gc sling failed: %v\noutput: %s", err, out)
	}
	slingOutput := out

	workflowID := waitForGraphWorkflowRootForInputConvoy(t, cityDir, convoyID, slingOutput, 10*time.Second)
	return convoyID, workflowID
}

func waitForGraphWorkflowRootForInputConvoy(t *testing.T, cityDir, inputConvoyID, slingOutput string, timeout time.Duration) string {
	t.Helper()

	deadline := time.Now().Add(timeout)
	var lastErr error
	var lastList string
	for time.Now().Before(deadline) {
		workflowID, rawList, err := findGraphWorkflowRootForInputConvoy(cityDir, inputConvoyID)
		if err == nil && workflowID != "" {
			return workflowID
		}
		lastErr = err
		lastList = rawList
		time.Sleep(200 * time.Millisecond)
	}
	inputConvoy := showBead(t, cityDir, inputConvoyID)
	t.Fatalf("timed out waiting for graph.v2 workflow root for input convoy %s: %v\ngc sling output:\n%s\ninput convoy:\n%+v\nbd list:\n%s", inputConvoyID, lastErr, slingOutput, inputConvoy, lastList)
	return ""
}

func findGraphWorkflowRootForInputConvoy(cityDir, inputConvoyID string) (string, string, error) {
	out, err := bdDolt(cityDir, "list", "--json", "--all", "--limit=0")
	if err != nil {
		return "", out, fmt.Errorf("bd list --json failed: %w", err)
	}
	var beads []graphBead
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &beads); err != nil {
		return "", out, fmt.Errorf("unmarshal bead list: %w", err)
	}

	for _, bead := range beads {
		if bead.ID == inputConvoyID && beadType(bead) != "convoy" {
			return "", out, fmt.Errorf("input target %s is type %q, want convoy", inputConvoyID, beadType(bead))
		}
	}
	for _, bead := range beads {
		if metaValue(bead, "gc.kind") != "workflow" {
			continue
		}
		if metaValue(bead, "gc.input_convoy_id") == inputConvoyID {
			return bead.ID, out, nil
		}
	}
	return "", out, fmt.Errorf("no workflow root found for input convoy %s", inputConvoyID)
}

func waitForBeadClosed(t *testing.T, cityDir, beadID string, timeout time.Duration) graphBead {
	t.Helper()
	timeout = clampToTestDeadline(t, timeout, waitDiagnosticsMargin)

	var waitErr error
	if bead, err := waitForBeadCondition(t, cityDir, beadID, timeout, func(bead graphBead) bool {
		return bead.Status == "closed"
	}); err == nil {
		return bead
	} else {
		waitErr = err
		t.Logf("waitForBeadClosed(%s) ended with %v; collecting diagnostics", beadID, err)
	}
	fatalWithWorkflowDiagnostics(t, cityDir, beadID, waitErr)
	return graphBead{}
}

// waitDiagnosticsMargin is how much of the test's own deadline a bead wait
// leaves for writing its diagnostics (clampToTestDeadline says why).
const waitDiagnosticsMargin = 90 * time.Second

// graphWorkflowStallWindow is how long a workflow may go without advancing
// before waitForWorkflowBeadClosed declares it wedged. On an 18-core macOS
// host at 1-minute load 150-230, where each of these tests' steps took a
// minute or more, the longest gap between two advances was under two and a
// half minutes: a step that waited out two worker restarts. The window gives
// about three times that. Too short a window fails a slow host's healthy run.
// Too long a one only delays the report of a wedged workflow, which the test's
// own deadline also bounds.
const graphWorkflowStallWindow = 7 * time.Minute

// graphWorkflowPollInterval is how often waitForWorkflowBeadClosed reads the
// store. It sets how soon the wait sees a close, never whether it passes.
const graphWorkflowPollInterval = time.Second

// waitForWorkflowBeadClosed waits for beadID, the root workflowID or one of
// its beads, to close, and returns it as last read. It is a hang detector, not
// a bound on how long the workflow takes: it fails only when the workflow
// stops advancing for graphWorkflowStallWindow, or when the test's own
// deadline comes within waitDiagnosticsMargin. A loaded host slows every step,
// but each step still advances the workflow.
func waitForWorkflowBeadClosed(t *testing.T, cityDir, workflowID, beadID string) graphBead {
	t.Helper()

	var backstop time.Time
	if deadline, ok := t.Deadline(); ok {
		backstop = deadline.Add(-waitDiagnosticsMargin)
	}
	ticker := time.NewTicker(graphWorkflowPollInterval)
	defer ticker.Stop()

	var best workflowAdvance
	bestScore, lastAdvance := -1, time.Now()
	for {
		beads, err := listGraphBeads(cityDir)
		if err != nil {
			t.Logf("bd list error while waiting for %s (retrying): %v", beadID, err)
		} else {
			for _, bead := range beads {
				if bead.ID == beadID && bead.Status == "closed" {
					return bead
				}
			}
			if seen := workflowAdvanceOf(beads, workflowID); seen.score() > bestScore {
				best, bestScore, lastAdvance = seen, seen.score(), time.Now()
			}
		}

		var waitErr error
		switch {
		case time.Since(lastAdvance) >= graphWorkflowStallWindow:
			waitErr = fmt.Errorf("workflow %s made no progress for %s, after it reached %s", workflowID, graphWorkflowStallWindow, best)
		case !backstop.IsZero() && time.Now().After(backstop):
			waitErr = fmt.Errorf("the test's own deadline is %s away, with workflow %s at %s", waitDiagnosticsMargin, workflowID, best)
		}
		if waitErr != nil {
			t.Logf("waitForWorkflowBeadClosed(%s) ended with %v; collecting diagnostics", beadID, waitErr)
			fatalWithWorkflowDiagnostics(t, cityDir, beadID, waitErr)
		}
		<-ticker.C
	}
}

// workflowAdvance counts how far a workflow has got: its beads, which are the
// root and every bead whose gc.root_bead_id names it, and how many of them are
// claimed or closed.
type workflowAdvance struct {
	beads, claimed, closed int
}

func workflowAdvanceOf(beads []graphBead, workflowID string) workflowAdvance {
	var a workflowAdvance
	for _, bead := range beads {
		if bead.ID != workflowID && metaValue(bead, "gc.root_bead_id") != workflowID {
			continue
		}
		a.beads++
		switch bead.Status {
		case "in_progress":
			a.claimed++
		case "closed":
			a.closed++
		}
	}
	return a
}

// score rises with each bead the controller adds and with each claim and
// close, and falls when a claim is given back, so a wait that counts only a
// new high as progress does not take a claim-and-release loop for progress.
func (a workflowAdvance) score() int {
	return a.beads + a.claimed + 2*a.closed
}

func (a workflowAdvance) String() string {
	return fmt.Sprintf("%d beads, %d claimed, %d closed", a.beads, a.claimed, a.closed)
}

// listGraphBeads reads every bead in the city's store.
func listGraphBeads(cityDir string) ([]graphBead, error) {
	out, err := bdDolt(cityDir, "list", "--json", "--all", "--limit=0")
	if err != nil {
		return nil, fmt.Errorf("bd list --json failed: %w\noutput: %s", err, out)
	}
	var beads []graphBead
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &beads); err != nil {
		return nil, fmt.Errorf("unmarshal bead list: %w", err)
	}
	return beads, nil
}

// fatalWithWorkflowDiagnostics fails the test for a wait on beadID that ended
// with waitErr, printing the store, the ready queues, the worker session and
// the traces a reader needs to tell a slow workflow from a wedged one.
func fatalWithWorkflowDiagnostics(t *testing.T, cityDir, beadID string, waitErr error) {
	t.Helper()

	out, err := bdDolt(cityDir, "list", "--json", "--all", "--limit=0")
	if err != nil {
		t.Fatalf("timed out waiting for bead %s to close; bd list failed: %v\noutput: %s", beadID, err, out)
	}
	readyOut, readyErr := bdDolt(cityDir, "ready", "--json", "--limit=0")
	if readyErr != nil {
		readyOut = fmt.Sprintf("bd ready failed: %v\noutput: %s", readyErr, readyOut)
	}
	readyAssigneeOut, readyAssigneeErr := bdDolt(cityDir, "ready", "--json", "--limit=0", "--assignee=worker")
	if readyAssigneeErr != nil {
		readyAssigneeOut = fmt.Sprintf("bd ready --assignee failed: %v\noutput: %s", readyAssigneeErr, readyAssigneeOut)
	}
	sessionListOut, sessionListErr := gcDolt(cityDir, "session", "list")
	if sessionListErr != nil {
		sessionListOut = fmt.Sprintf("gc session list failed: %v\noutput: %s", sessionListErr, sessionListOut)
	}
	sessionPeekOut, sessionPeekErr := gcDolt(cityDir, "session", "peek", "worker")
	if sessionPeekErr != nil {
		sessionPeekOut = fmt.Sprintf("gc session peek worker failed: %v\noutput: %s", sessionPeekErr, sessionPeekOut)
	}
	traceOut := readOptionalFile(filepath.Join(cityDir, "graph-workflow-trace.log"))
	workflowTraceOut := readGraphWorkflowTraceFiles(cityDir)
	t.Fatalf("waiting for bead %s to close failed: %v\nready:\n%s\nready worker:\n%s\nsessions:\n%s\nworker peek:\n%s\ntrace:\n%s\nworkflow trace:\n%s\nbeads:\n%s",
		beadID, waitErr, readyOut, readyAssigneeOut, sessionListOut, sessionPeekOut, traceOut, workflowTraceOut, out)
}

func readGraphWorkflowTraceFiles(cityDir string) string {
	tracePaths := []string{
		citylayout.ControlDispatcherTraceDefaultPath(cityDir),
		citylayout.ControlDispatcherTraceDefaultPathFor(cityDir, "core.control-dispatcher"),
	}
	var traces []string
	for _, path := range tracePaths {
		traces = append(traces, fmt.Sprintf("%s:\n%s", path, readOptionalFile(path)))
	}
	return strings.Join(traces, "\n\n")
}

func readOptionalFile(path string) string {
	data, err := os.ReadFile(path)
	if err != nil {
		return fmt.Sprintf("read %s failed: %v", path, err)
	}
	return string(data)
}

func showBead(t *testing.T, cityDir, beadID string) graphBead {
	t.Helper()

	bead, err := tryShowBead(cityDir, beadID)
	if err != nil {
		t.Fatal(err)
	}
	return bead
}

func tryShowBead(cityDir, beadID string) (graphBead, error) {
	out, err := bdDolt(cityDir, "show", beadID, "--json")
	if err != nil {
		return graphBead{}, fmt.Errorf("bd show --json %s failed: %v\noutput: %s", beadID, err, out)
	}
	var bead graphBead
	trimmed := strings.TrimSpace(extractJSONPayload(out))
	if err := json.Unmarshal([]byte(trimmed), &bead); err == nil {
		return bead, nil
	}
	var beads []graphBead
	if err := json.Unmarshal([]byte(trimmed), &beads); err != nil {
		return graphBead{}, fmt.Errorf("unmarshal bead %s: %v\njson: %s", beadID, err, out)
	}
	if len(beads) == 0 {
		return graphBead{}, fmt.Errorf("bd show --json %s returned no beads\njson: %s", beadID, out)
	}
	return beads[0], nil
}

func mustFindWorkflowBeadByRefSuffix(t *testing.T, cityDir, workflowID, suffix string) graphBead {
	t.Helper()

	out, err := bdDolt(cityDir, "list", "--json", "--all", "--limit=0")
	if err != nil {
		t.Fatalf("bd list --json failed: %v\noutput: %s", err, out)
	}
	var beads []graphBead
	if err := json.Unmarshal([]byte(strings.TrimSpace(extractJSONPayload(out))), &beads); err != nil {
		t.Fatalf("unmarshal bead list: %v\njson: %s", err, out)
	}
	for _, bead := range beads {
		ref := bead.Ref
		if ref == "" {
			ref = metaValue(bead, "gc.step_ref")
		}
		if metaValue(bead, "gc.root_bead_id") == workflowID && strings.HasSuffix(ref, suffix) {
			return bead
		}
	}
	t.Fatalf("no bead with ref suffix %s found for workflow %s", suffix, workflowID)
	return graphBead{}
}

func extractJSONPayload(raw string) string {
	data := []byte(raw)
	for i, b := range data {
		if b != '{' && b != '[' {
			continue
		}
		candidate := bytes.TrimSpace(data[i:])
		if json.Valid(candidate) {
			return string(candidate)
		}
	}
	return raw
}

func readWorkflowReport(t *testing.T, cityDir string) string {
	t.Helper()

	path := filepath.Join(cityDir, "graph-workflow-steps.log")
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		data, err := os.ReadFile(path)
		if err == nil && len(strings.TrimSpace(string(data))) > 0 {
			return string(data)
		}
		time.Sleep(100 * time.Millisecond)
	}

	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading workflow report: %v", err)
	}
	return string(data)
}

// clampToTestDeadline shortens a wait so that, if it runs out, the caller
// still has margin before the test binary's own deadline to write its
// diagnostics. Under bazel, --test_timeout becomes -test.timeout and a remote
// action is killed at that same instant with its log discarded, so a wait
// sized for go test's 30m budget (reviewWorkflowTimeout is 24m) would end in a
// bare "timed out" with nothing to debug. Outside bazel the go test deadline is
// far enough away that nothing changes.
func clampToTestDeadline(t *testing.T, timeout, margin time.Duration) time.Duration {
	t.Helper()
	deadline, ok := t.Deadline()
	if !ok {
		return timeout
	}
	remaining := time.Until(deadline) - margin
	if remaining >= timeout {
		return timeout
	}
	if remaining < time.Second {
		remaining = time.Second
	}
	t.Logf("waiting %s instead of %s: the test deadline is %s away", remaining.Round(time.Second), timeout, time.Until(deadline).Round(time.Second))
	return remaining
}
