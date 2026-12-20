package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"path/filepath"
	goruntime "runtime"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/events"
	"github.com/gastownhall/gascity/internal/orders"
	"github.com/gastownhall/gascity/internal/pidutil"
	"github.com/gastownhall/gascity/internal/processgroup/processgrouptest"
	"github.com/gastownhall/gascity/internal/runtime/proctable"
)

// runningRunProcess returns the test process itself as the process a run's
// command runs as: a live pid with the start identity the host gives it.
func runningRunProcess(t *testing.T) orders.RunProcess {
	t.Helper()
	pid := os.Getpid()
	start, err := proctable.ProcessIdentity(pid)
	if err != nil {
		t.Skipf("this host cannot read a process start identity: %v", err)
	}
	return orders.RunProcess{PID: pid, Start: start}
}

// endedRunProcess returns a run process that is no longer running: the test
// process's pid with a start identity it does not have, which is how a record
// reads once its process has exited and the host has given the pid to another.
func endedRunProcess(t *testing.T) orders.RunProcess {
	t.Helper()
	process := runningRunProcess(t)
	process.Start = "ended-" + process.Start
	return process
}

// createOrderRun creates an open tracking bead for scoped in store, launched
// with timeout, and records process as the process its command runs as when
// process names one.
func createOrderRun(t *testing.T, store beads.Store, scoped string, timeout time.Duration, process orders.RunProcess) orders.OrderRun {
	t.Helper()
	front := orders.NewStore(beads.OrdersStore{Store: store})
	run, err := front.CreateRun(scoped, orders.RunOpts{Timeout: timeout})
	if err != nil {
		t.Fatalf("CreateRun(%s): %v", scoped, err)
	}
	if process != (orders.RunProcess{}) {
		if err := front.SetProcess(run.ID, process); err != nil {
			t.Fatalf("SetProcess(%s): %v", run.ID, err)
		}
		run.Process = process
	}
	return run
}

func TestOrderRunProcessRunningTellsTheRecordedProcessFromALaterOne(t *testing.T) {
	running := runningRunProcess(t)
	for _, tc := range []struct {
		name    string
		process orders.RunProcess
		want    bool
	}{
		{name: "the recorded process", process: running, want: true},
		{name: "a later process given its pid", process: endedRunProcess(t), want: false},
		{name: "no process", process: orders.RunProcess{}, want: false},
		{name: "a pid with no start identity", process: orders.RunProcess{PID: running.PID}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := orderRunProcessRunning(tc.process); got != tc.want {
				t.Fatalf("orderRunProcessRunning(%+v) = %v, want %v", tc.process, got, tc.want)
			}
		})
	}
}

func TestOrderRunOutlivesItsDispatchOnlyInsideItsRecordedTimeout(t *testing.T) {
	// A run no dispatch in this process holds keeps its gate while the command
	// its bead records is still running, but only for the timeout it was
	// launched with plus the window: its controller would have killed it then,
	// and that controller may be gone.
	now := time.Now()
	cutoff := now.Add(-orderTrackingSweepWatchdogStaleAfter)
	running := runningRunProcess(t)
	for _, tc := range []struct {
		name string
		run  orders.OrderRun
		want bool
	}{
		{name: "running, inside its timeout", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Timeout: 2 * time.Hour, Process: running}, want: true},
		{name: "running, past its timeout and the window", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Timeout: time.Hour - orderTrackingSweepWatchdogStaleAfter, Process: running}, want: false},
		{name: "running, with no recorded timeout", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Process: running}, want: false},
		{name: "running, with an outcome recorded", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Timeout: 2 * time.Hour, Process: running, Outcome: orders.RunOutcomeExec}, want: false},
		{name: "ended, inside its timeout", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Timeout: 2 * time.Hour, Process: endedRunProcess(t)}, want: false},
		{name: "no command recorded, inside its timeout", run: orders.OrderRun{CreatedAt: now.Add(-time.Hour), Timeout: 2 * time.Hour}, want: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := orderRunOutlivesItsDispatch(tc.run, cutoff); got != tc.want {
				t.Fatalf("orderRunOutlivesItsDispatch(%+v) = %v, want %v", tc.run, got, tc.want)
			}
		})
	}
}

func TestOrderRunsInFlightCountsRunsThatShareAnID(t *testing.T) {
	// Scope-local file stores mint the same ids, so a city run and a rig run can
	// hold one id at once; the first to end must not release the other.
	var runs orderRunsInFlight
	runs.add("gc-1")
	runs.add("gc-1")
	runs.done("gc-1")
	if !runs.holds("gc-1") {
		t.Fatal("gc-1 released while its second run is still in flight")
	}
	runs.done("gc-1")
	if runs.holds("gc-1") {
		t.Fatal("gc-1 still held after both of its runs ended")
	}
	var none *orderRunsInFlight
	if none.holds("gc-1") {
		t.Fatal("a nil set holds gc-1")
	}
}

// bootSweepStores runs the boot orphan sweep over a city with one rig,
// frontend, whose city store is cityStore and whose rig store is rigStore.
func bootSweepStores(t *testing.T, cityStore, rigStore beads.Store) {
	t.Helper()
	cityPath := t.TempDir()
	rigPath := filepath.Join(cityPath, "frontend")
	prev := newCityRuntimeOpenSweepStore
	newCityRuntimeOpenSweepStore = func(scopeRoot, _ string) (beads.Store, error) {
		switch filepath.Clean(scopeRoot) {
		case filepath.Clean(cityPath):
			return cityStore, nil
		case filepath.Clean(rigPath):
			return rigStore, nil
		}
		return nil, errors.New("no store at " + scopeRoot)
	}
	t.Cleanup(func() { newCityRuntimeOpenSweepStore = prev })
	var stderr bytes.Buffer
	cr := &CityRuntime{
		cityPath:  cityPath,
		cityName:  "test-city",
		rec:       events.Discard,
		stdout:    io.Discard,
		stderr:    &stderr,
		logPrefix: "gc test",
	}
	cr.sweepOrphanedOrderTrackingAtBoot(&config.City{
		Workspace: config.Workspace{Name: "test-city"},
		Rigs:      []config.Rig{{Name: "frontend", Path: rigPath}},
	})
	if strings.Contains(stderr.String(), "order tracking sweep") {
		t.Fatalf("boot sweep reported a failure: %s", stderr.String())
	}
}

func TestBootSweepKeepsTheGateOfARunStillGoing(t *testing.T) {
	// A controller that crashed left its exec runs going: their commands run in
	// their own process groups, and nothing canceled them. Each one's open
	// tracking bead is still its order's single-flight gate, so the next
	// controller's boot sweep must leave it open, or the order starts a second
	// run beside the first. The rig store is swept as well as the city store.
	cityStore := beads.NewMemStore()
	rigStore := beads.NewMemStore()
	running := runningRunProcess(t)
	cityRun := createOrderRun(t, cityStore, "dolt-health", 300*time.Second, running)
	rigRun := createOrderRun(t, rigStore, "refinery-reconcile:rig:frontend", 9000*time.Second, running)

	bootSweepStores(t, cityStore, rigStore)

	if got := orderTrackingStatus(t, cityStore, cityRun.ID); got != "open" {
		t.Errorf("city tracking %s of a run still going = %s after the boot sweep, want open", cityRun.ID, got)
	}
	if got := orderTrackingStatus(t, rigStore, rigRun.ID); got != "open" {
		t.Errorf("rig tracking %s of a run still going = %s after the boot sweep, want open", rigRun.ID, got)
	}
}

func TestBootSweepReleasesTheGateOfARunThatEnded(t *testing.T) {
	// A restart that interrupted a run leaves its tracking bead open when the
	// stopping controller cannot close it, as when the bead store is not
	// answering. The run has ended with that controller, so the boot sweep must
	// close its bead whatever timeout it records, in a rig's store as in the
	// city's: otherwise the order stays shut for the run's whole timeout.
	cityStore := beads.NewMemStore()
	rigStore := beads.NewMemStore()
	ended := []struct {
		store beads.Store
		run   orders.OrderRun
		what  string
	}{
		{store: rigStore, run: createOrderRun(t, rigStore, "refinery-reconcile:rig:frontend", 9000*time.Second, endedRunProcess(t)), what: "rig run whose command ended"},
		{store: rigStore, run: createOrderRun(t, rigStore, "pr-review:rig:frontend", 9000*time.Second, orders.RunProcess{}), what: "rig run with no command recorded"},
		{store: cityStore, run: createOrderRun(t, cityStore, "dolt-health", 300*time.Second, endedRunProcess(t)), what: "city run whose command ended"},
		{store: cityStore, run: createOrderRun(t, cityStore, "digest", 300*time.Second, orders.RunProcess{}), what: "city run with no command recorded"},
	}

	bootSweepStores(t, cityStore, rigStore)

	for _, tc := range ended {
		if got := orderTrackingStatus(t, tc.store, tc.run.ID); got != "closed" {
			t.Errorf("tracking %s of a %s = %s after the boot sweep, want closed", tc.run.ID, tc.what, got)
		}
	}
}

func TestOrderTrackingSweepWatchdogKeepsTheGateOfARunThatOutlivedItsController(t *testing.T) {
	// No dispatch of this controller holds a run a previous controller left
	// going, so its gate rests on the command its bead records: open while the
	// command runs, inside the timeout the run was launched with plus the
	// window, and closed once that has passed, since no controller is left to
	// kill the run at its timeout.
	longPass := orders.Order{Name: "long-pass", Rig: "frontend", Exec: "true", Trigger: "cooldown", Interval: "60s", Timeout: "300s"}
	for _, pass := range staleWatchdogPasses {
		t.Run(pass.name, func(t *testing.T) {
			rigStore := beads.NewMemStore()
			run := createOrderRun(t, rigStore, longPass.ScopedName(), 300*time.Second, runningRunProcess(t))
			cr := newOrderTrackingWatchdogRigRuntime(t, rigStore, []orders.Order{longPass}, "")

			runStaleWatchdogPass(cr, pass.read, run.CreatedAt.Add(300*time.Second+orderTrackingSweepWatchdogStaleAfter-time.Second))
			if got := orderTrackingStatus(t, rigStore, run.ID); got != "open" {
				t.Fatalf("tracking of a run whose command is still running, inside its timeout plus the window = %s, want open", got)
			}

			cr.orderSweepWatchdogLast = time.Time{}
			cr.orderSweepWatchdogNotClosedDue = time.Time{}
			runStaleWatchdogPass(cr, pass.read, run.CreatedAt.Add(300*time.Second+orderTrackingSweepWatchdogStaleAfter+time.Second))
			if got := orderTrackingStatus(t, rigStore, run.ID); got != "closed" {
				t.Fatalf("tracking of a run whose command is still running, past its timeout plus the window = %s, want closed", got)
			}
		})
	}
}

// unansweringStore is a MemStore that refuses every write while down, as a
// bead store does while its server is not answering.
type unansweringStore struct {
	*beads.MemStore
	down atomic.Bool
}

var errStoreNotAnswering = errors.New("connection refused (circuit breaker tripped)")

func (s *unansweringStore) Update(id string, opts beads.UpdateOpts) error {
	if s.down.Load() {
		return errStoreNotAnswering
	}
	return s.MemStore.Update(id, opts)
}

func (s *unansweringStore) SetMetadata(id, key, value string) error {
	if s.down.Load() {
		return errStoreNotAnswering
	}
	return s.MemStore.SetMetadata(id, key, value)
}

func (s *unansweringStore) Close(id string) error {
	if s.down.Load() {
		return errStoreNotAnswering
	}
	return s.MemStore.Close(id)
}

func (s *unansweringStore) CloseAll(ids []string, metadata map[string]string) (int, error) {
	if s.down.Load() {
		return 0, errStoreNotAnswering
	}
	return s.MemStore.CloseAll(ids, metadata)
}

func TestOrderTrackingSweepWatchdogReleasesTheGateOfARunWhoseCloseFailed(t *testing.T) {
	// The run ended while the bead store was not answering, so neither its
	// outcome nor its close landed and its tracking bead is still open with
	// the run's timeout on it. The supervisor stayed up, so the dispatcher
	// knows the run is over: the watchdog must release the order's gate at
	// its window, not hold it for the rest of the run's timeout.
	longPass := orders.Order{Name: "long-pass", Rig: "frontend", Exec: "true", Trigger: "cooldown", Interval: "60s", Timeout: "300s"}
	for _, pass := range staleWatchdogPasses {
		t.Run(pass.name, func(t *testing.T) {
			rigStore := &unansweringStore{MemStore: beads.NewMemStore()}
			storeGoesDown := func(context.Context, string, string, []string) ([]byte, error) {
				rigStore.down.Store(true)
				return nil, nil
			}
			od := buildOrderDispatcherFromListExec([]orders.Order{longPass}, rigStore, nil, storeGoesDown, nil).(*memoryOrderDispatcher)
			od.dispatch(context.Background(), t.TempDir(), time.Now())
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			if !od.drain(ctx) {
				t.Fatalf("run of %s did not end", longPass.ScopedName())
			}
			rigStore.down.Store(false)
			var open []orders.OrderRun
			for _, b := range trackingBeads(t, rigStore, orders.RunLabel(longPass.ScopedName())) {
				if run, ok := orders.RunFromTrackingBead(b); ok && run.Open {
					open = append(open, run)
				}
			}
			if len(open) != 1 || open[0].Outcome != orders.RunOutcomeNone || open[0].Timeout != 300*time.Second {
				t.Fatalf("open tracking runs after a run whose writes failed = %+v, want one with no outcome and its 5m0s timeout", open)
			}
			cr := newOrderTrackingWatchdogRigRuntime(t, rigStore, []orders.Order{longPass}, "")
			cr.od = od

			runStaleWatchdogPass(cr, pass.read, open[0].CreatedAt.Add(orderTrackingSweepWatchdogStaleAfter+time.Second))
			if got := orderTrackingStatus(t, rigStore, open[0].ID); got != "closed" {
				t.Fatalf("tracking of a run whose close failed, past the window and inside its timeout = %s, want closed", got)
			}
		})
	}
}

// commandPIDFile returns an exec command that writes the pid of the shell it
// runs in to a file, and the file's path.
func commandPIDFile(t *testing.T) (string, string) {
	t.Helper()
	if goruntime.GOOS == "windows" {
		t.Skip("the command writes its pid with a POSIX shell's $$")
	}
	path := filepath.Join(t.TempDir(), "pid")
	return "echo $$ > " + path, path
}

// recordedCommandPID checks that run records the pid the command wrote to
// path, with a start identity, as the process its command ran as.
func recordedCommandPID(t *testing.T, run orders.OrderRun, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the command's pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatalf("the command's pid %q: %v", data, err)
	}
	if run.Process.PID != pid || run.Process.Start == "" {
		t.Fatalf("tracking %s records process %+v, want pid %d, the command's shell, with its start identity", run.ID, run.Process, pid)
	}
}

func TestDispatchedExecRunRecordsTheProcessItsCommandRunsAs(t *testing.T) {
	// A sweep in another process, or after the controller restarts, can tell
	// an exec run is still going only from the process its tracking bead
	// records, so the dispatcher records the command's process once it starts.
	command, pidFile := commandPIDFile(t)
	order := orders.Order{Name: "records-pid", Exec: command, Trigger: "cooldown", Interval: "1h"}
	store := beads.NewMemStore()
	od := buildOrderDispatcherFromListExec([]orders.Order{order}, store, nil, nil, nil).(*memoryOrderDispatcher)
	od.dispatch(context.Background(), t.TempDir(), time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if !od.drain(ctx) {
		t.Fatalf("run of %s did not end", order.ScopedName())
	}

	all := trackingBeads(t, store, orders.RunLabel(order.ScopedName()))
	if len(all) != 1 {
		t.Fatalf("tracking beads of %s = %d, want 1", order.ScopedName(), len(all))
	}
	run, ok := orders.RunFromTrackingBead(all[0])
	if !ok {
		t.Fatalf("tracking bead %s decodes as no run", all[0].ID)
	}
	recordedCommandPID(t, run, pidFile)
}

func TestOrderRunExecTrackedRecordsTheProcessItsCommandRunsAs(t *testing.T) {
	// A manual `gc order run` holds its tracking bead in its own process, where
	// the controller's watchdog cannot see it, so it too records the process
	// its command runs as.
	disableManagedDoltRecoveryForTest(t)
	command, pidFile := commandPIDFile(t)
	cityDir := t.TempDir()
	writeFile(t, filepath.Join(cityDir, "city.toml"), "[workspace]\nname = \"test-city\"\nprefix = \"ct\"\n")
	cfg, err := loadCityConfig(cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	store := beads.NewMemStore()
	a := orders.Order{Name: "records-pid", Trigger: "cooldown", Interval: "1m", Exec: command}

	var stdout, stderr bytes.Buffer
	if code := doOrderRunExecTracked(a, cityDir, cfg, orders.NewStore(beads.OrdersStore{Store: store}), nil, nil, &stdout, &stderr); code != 0 {
		t.Fatalf("doOrderRunExecTracked = %d, want 0; stderr: %s", code, stderr.String())
	}

	all := trackingBeads(t, store, orders.RunLabel(a.ScopedName()))
	if len(all) != 1 {
		t.Fatalf("tracking beads of %s = %d, want 1", a.ScopedName(), len(all))
	}
	run, ok := orders.RunFromTrackingBead(all[0])
	if !ok {
		t.Fatalf("tracking bead %s decodes as no run", all[0].ID)
	}
	recordedCommandPID(t, run, pidFile)
}

// commandPIDFileThenSleep returns an exec command that writes the pid of the
// shell it runs in to a file and then runs on as that same process for a
// minute, and the file's path.
func commandPIDFileThenSleep(t *testing.T) (string, string) {
	t.Helper()
	command, path := commandPIDFile(t)
	return command + "; exec sleep 60", path
}

// processWriteOutageStore is a MemStore whose server does not answer its first
// metadata write, the one a run makes to record its command's process, and
// answers every write after it. That write fails only once the command has
// written its pid to pidFile, so the command is running when its run learns
// that its process went unrecorded.
type processWriteOutageStore struct {
	*beads.MemStore
	pidFile string
	refused atomic.Bool
}

func (s *processWriteOutageStore) SetMetadata(id, key, value string) error {
	if s.refused.CompareAndSwap(false, true) {
		waitForCommandPID(s.pidFile)
		return errStoreNotAnswering
	}
	return s.MemStore.SetMetadata(id, key, value)
}

// waitForCommandPID waits for path to hold the pid a command writes there. The
// command runs in a shell its run starts, and the file is the only sign of the
// shell's progress the test can read, so the wait polls the file within the
// hang budget. A wait that runs out returns too, and the test then fails in
// checkCommandStopped.
func waitForCommandPID(path string) {
	pollWithinHangBudget(func() bool {
		data, err := os.ReadFile(path)
		if err != nil {
			return false
		}
		_, err = strconv.Atoi(strings.TrimSpace(string(data)))
		return err == nil
	})
}

// checkCommandStopped checks that the command that wrote its pid to path no
// longer runs, and that its run ended in elapsed well short of the minute the
// command runs for when nothing stops it.
func checkCommandStopped(t *testing.T, path string, elapsed time.Duration) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("reading the command's pid: %v", err)
	}
	pid, err := strconv.Atoi(strings.TrimSpace(string(data)))
	if err != nil {
		t.Fatalf("the command's pid %q: %v", data, err)
	}
	if pidutil.Alive(pid) {
		t.Fatalf("the command (pid %d) still runs after its run ended", pid)
	}
	if elapsed >= 30*time.Second {
		t.Fatalf("the run took %s, want its command stopped rather than run to its end", elapsed)
	}
}

// checkRunFailedUnrecorded checks that store holds one tracking bead of scoped,
// closed with the exec-failed outcome and recording no process.
func checkRunFailedUnrecorded(t *testing.T, store beads.Store, scoped string) {
	t.Helper()
	all := trackingBeads(t, store, orders.RunLabel(scoped))
	if len(all) != 1 {
		t.Fatalf("tracking beads of %s = %d, want 1", scoped, len(all))
	}
	run, ok := orders.RunFromTrackingBead(all[0])
	if !ok {
		t.Fatalf("tracking bead %s decodes as no run", all[0].ID)
	}
	if run.Open || run.Outcome != orders.RunOutcomeExecFailed || run.Process != (orders.RunProcess{}) {
		t.Fatalf("tracking run whose process went unrecorded = %+v, want it closed, exec-failed and recording no process", run)
	}
}

func TestOrderRunExecTrackedStopsACommandWhoseProcessGoesUnrecorded(t *testing.T) {
	// The controller's watchdog cannot see a `gc order run` run, so it keeps
	// the run's tracking bead only while the bead records a running process.
	// When the bead store does not take that record, the command must not run
	// on with its order's gate open: the run stops it and fails, and its
	// outcome and close land once the store answers again.
	processgrouptest.RequireRealProcessSignals(t)
	disableManagedDoltRecoveryForTest(t)
	command, pidFile := commandPIDFileThenSleep(t)
	t.Cleanup(func() { processgrouptest.KillFromPIDFile(t, pidFile) })
	cityDir := t.TempDir()
	writeFile(t, filepath.Join(cityDir, "city.toml"), "[workspace]\nname = \"test-city\"\nprefix = \"ct\"\n")
	cfg, err := loadCityConfig(cityDir)
	if err != nil {
		t.Fatalf("loadCityConfig: %v", err)
	}
	store := &processWriteOutageStore{MemStore: beads.NewMemStore(), pidFile: pidFile}
	a := orders.Order{Name: "unrecorded", Trigger: "cooldown", Interval: "1m", Exec: command}

	var stdout, stderr bytes.Buffer
	began := time.Now()
	code := doOrderRunExecTracked(a, cityDir, cfg, orders.NewStore(beads.OrdersStore{Store: store}), nil, nil, &stdout, &stderr)
	elapsed := time.Since(began)
	if code == 0 {
		t.Fatalf("doOrderRunExecTracked = 0, want the run failed; stdout: %s", stdout.String())
	}
	if !strings.Contains(stderr.String(), errStoreNotAnswering.Error()) {
		t.Fatalf("stderr = %q, want it to name the refused process record", stderr.String())
	}
	checkCommandStopped(t, pidFile, elapsed)
	checkRunFailedUnrecorded(t, store, a.ScopedName())
}

func TestDispatchedExecRunStopsACommandWhoseProcessGoesUnrecorded(t *testing.T) {
	// The in-flight set holds a dispatched run's gate only while this
	// controller lives. After a crash, the boot sweep keeps the run's bead only
	// while it records a running process, so the dispatcher too stops a
	// command whose process went unrecorded, and the run fails.
	processgrouptest.RequireRealProcessSignals(t)
	command, pidFile := commandPIDFileThenSleep(t)
	t.Cleanup(func() { processgrouptest.KillFromPIDFile(t, pidFile) })
	order := orders.Order{Name: "unrecorded", Exec: command, Trigger: "cooldown", Interval: "1h"}
	store := &processWriteOutageStore{MemStore: beads.NewMemStore(), pidFile: pidFile}
	od := buildOrderDispatcherFromListExec([]orders.Order{order}, store, nil, nil, nil).(*memoryOrderDispatcher)
	began := time.Now()
	od.dispatch(context.Background(), t.TempDir(), time.Now())
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	if !od.drain(ctx) {
		t.Fatalf("run of %s did not end", order.ScopedName())
	}
	checkCommandStopped(t, pidFile, time.Since(began))
	checkRunFailedUnrecorded(t, store, order.ScopedName())
}
