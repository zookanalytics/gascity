package main

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/gastownhall/gascity/internal/orders"
	"github.com/gastownhall/gascity/internal/pidutil"
	"github.com/gastownhall/gascity/internal/runtime/proctable"
)

// An open tracking bead is its order's single-flight gate, so a sweep that
// closes one under a run still going lets the order start a second run beside
// it, and a sweep that keeps one whose run has ended holds the order shut for
// nothing. A tracking bead outlives its run when the run's process dies before
// it can close the bead (a controller restart or crash), or when the close
// fails, as it does while the bead store is not answering. What tells a
// sweep a run is still going is in this file: the dispatches this controller
// still has in flight (orderRunsInFlight), and the process an exec run's
// command runs as, which the tracking bead records once the command starts
// (orders.RunProcess).

// orderCommandStartedKey carries, on an exec run's context, the function
// shellExecRunner calls once the run's command has started.
type orderCommandStartedKey struct{}

// withOrderCommandStarted returns ctx carrying started, which shellExecRunner
// calls with the pid of the command it starts under ctx, after the command has
// started and before it waits for it. An error from started stops the command,
// and the runner returns that error. A run records the process its command
// runs as through started (recordOrderRunProcess), and a sweep that does not
// hold the run's dispatch keeps the run's tracking bead only while that record
// names a running process, so a command whose process went unrecorded must not
// go on with its order's gate open.
func withOrderCommandStarted(ctx context.Context, started func(pid int) error) context.Context {
	return context.WithValue(ctx, orderCommandStartedKey{}, started)
}

// orderCommandStarted calls the function withOrderCommandStarted put on ctx,
// if there is one, and returns its error.
func orderCommandStarted(ctx context.Context, pid int) error {
	if started, ok := ctx.Value(orderCommandStartedKey{}).(func(pid int) error); ok && started != nil {
		return started(pid)
	}
	return nil
}

// recordOrderRunProcess records on trackingID's bead the process its exec
// command started as, pid and start identity, so a sweep in another process,
// or after a controller restart, can tell the run is still going.
func recordOrderRunProcess(front *orders.Store, trackingID string, pid int) error {
	start, err := proctable.ProcessIdentity(pid)
	if err != nil {
		return fmt.Errorf("reading the start identity of order run %s's command (pid %d): %w", trackingID, pid, err)
	}
	return front.SetProcess(trackingID, orders.RunProcess{PID: pid, Start: start})
}

// orderRunProcessRunning reports whether process, the one a tracking bead
// records for its run's exec command, is still running: its pid is alive and
// its start identity is the recorded one, so a later process given the same
// pid does not pass for it. A process whose identity the host cannot read
// counts as running, so a host that cannot answer keeps the run's gate for its
// recorded timeout rather than opening it under a run that may be going.
func orderRunProcessRunning(process orders.RunProcess) bool {
	if process.PID <= 0 || process.Start == "" {
		return false
	}
	// Alive comes first: on Windows a process that has exited still answers
	// its identity while any handle holds it open.
	if !pidutil.Alive(process.PID) {
		return false
	}
	start, err := proctable.ProcessIdentity(process.PID)
	if err != nil {
		return !errors.Is(err, proctable.ErrProcessGone)
	}
	return start == process.Start
}

// orderRunOutlivesItsDispatch reports whether run's tracking bead must keep
// its order's gate although no dispatch in this process holds the run: its
// exec command, which the bead records, is still running, and the run is
// inside the timeout it was launched with plus the sweep window that cutoff
// ends. It is how a sweep sees a run a crashed controller left running, or one
// `gc order run` is running in another process. The timeout bounds it because
// the controller that would have killed the run at its timeout may be gone.
func orderRunOutlivesItsDispatch(run orders.OrderRun, cutoff time.Time) bool {
	return orderTrackingRunInsideTimeout(run, cutoff) && orderRunProcessRunning(run.Process)
}

// orderRunLiveKeep is the stale watchdog's keep: a tracking bead stays open
// while a dispatch of its run is in flight in this controller, whether in the
// active dispatcher or one a reload retired before its drain finished, and
// while its run outlives its dispatch (orderRunOutlivesItsDispatch). Every
// other stale tracking bead belongs to a run that has ended: one whose close
// failed, or one a previous controller started.
func (cr *CityRuntime) orderRunLiveKeep() orderRunKeep {
	var inFlight []*orderRunsInFlight
	for _, od := range append([]orderDispatcher{cr.od}, cr.retiredOrderDispatchers...) {
		if m, ok := od.(*memoryOrderDispatcher); ok && m != nil {
			inFlight = append(inFlight, m.inFlightRuns())
		}
	}
	return func(run orders.OrderRun, cutoff time.Time) bool {
		for _, runs := range inFlight {
			if runs.holds(run.ID) {
				return true
			}
		}
		return orderRunOutlivesItsDispatch(run, cutoff)
	}
}

// orderRunOutlivedItsControllerAt is the boot sweep's keep: nothing of this
// controller runs yet, so a tracking bead stays open only while its run
// outlives its dispatch (orderRunOutlivesItsDispatch), judged against the
// stale watchdog's window ending at now.
func orderRunOutlivedItsControllerAt(now time.Time) func(orders.OrderRun) bool {
	cutoff := now.Add(-orderTrackingSweepWatchdogStaleAfter)
	return func(run orders.OrderRun) bool {
		return orderRunOutlivesItsDispatch(run, cutoff)
	}
}
