package executionevent

import (
	"fmt"
	"testing"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
	"github.com/gastownhall/gascity/internal/events"
)

// countingGraphStore counts the metadata listings a sweep issues, split by
// shape: root listings (kind=workflow) versus per-root step listings
// (gc.root_bead_id=...). The completions sweep's cost story is exactly these
// two counters — 917 step listings per sweep per city was 7m41s of store
// reads to rediscover a converged state every hour (ga-wevcl).
type sweepCountingGraphStore struct {
	beads.Store
	rootLists int
	stepLists int
}

func (s *sweepCountingGraphStore) ListByMetadata(filter map[string]string, limit int, opts ...beads.QueryOpt) ([]beads.Bead, error) {
	if _, ok := filter[beadmeta.RootBeadIDMetadataKey]; ok {
		s.stepLists++
	}
	if filter[beadmeta.KindMetadataKey] == beadmeta.KindWorkflow {
		s.rootLists++
	}
	return s.Store.ListByMetadata(filter, limit, opts...)
}

// closedCompletionCorpus is completionCorpus with the roots ALSO closed — the
// long-finished-molecule shape that dominates a real store.
func closedCompletionCorpus(t *testing.T, n int) (beads.Store, []string, []string) {
	t.Helper()
	backing, rootIDs, stepIDs := completionCorpus(t, n)
	closed := "closed"
	for _, id := range rootIDs {
		if err := backing.Update(id, beads.UpdateOpts{Status: &closed}); err != nil {
			t.Fatalf("close root %s: %v", id, err)
		}
	}
	return backing, rootIDs, stepIDs
}

// droppingJournal wraps a durable fake but SILENTLY DROPS Record for one chosen
// subject, reproducing the best-effort FileRecorder.Record failure the stamp
// must tolerate (closed recorder, cross-process flock timeout, write error).
// Because the drop never reaches the log, List never returns that fact — so a
// warm re-derivation cannot re-confirm it, which is exactly the phantom the
// convergence stamp must not treat as a verified witness. It embeds the
// events.Provider INTERFACE (not *Fake) so it does not accidentally satisfy
// events.InFlightProvider and completedFacts takes its List branch.
type droppingJournal struct {
	events.Provider
	dropSubject string
	dropped     int
}

func (j *droppingJournal) Record(e events.Event) {
	if e.Subject == j.dropSubject {
		j.dropped++
		return
	}
	j.Provider.Record(e)
}

// assertNotStamped fails if the root carries a converged stamp.
func assertNotStamped(t *testing.T, store beads.Store, rootID, msg string) {
	t.Helper()
	root, err := store.Get(rootID)
	if err != nil {
		t.Fatal(err)
	}
	if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] != "" {
		t.Fatalf("%s: root %s is stamped converged", msg, rootID)
	}
}

// TestCompletionBackstopStampsOnlyVerifiedConvergenceThenSkips: an EMITTING
// pass must never stamp — its Record calls are fire-and-forget, and a stamp in
// the same pass would turn a silently dropped append into a permanent fact
// loss. The root converges one sweep later, when every fact reads back from
// the journal, and is skipped forever after.
func TestCompletionBackstopStampsOnlyVerifiedConvergenceThenSkips(t *testing.T) {
	backing, rootIDs, _ := closedCompletionCorpus(t, 3)
	store := &sweepCountingGraphStore{Store: backing}
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: store}}

	first := &CompletionBackstop{}
	r1 := first.Pass(journal, stores, "execution-reconcile")
	if !r1.SweepComplete || r1.Emitted != 3 || r1.RootsVisited != 3 {
		t.Fatalf("first sweep = %+v, want complete with 3 emitted over 3 roots", r1)
	}
	for _, id := range rootIDs {
		root, err := backing.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] != "" {
			t.Fatalf("root %s stamped by the pass that EMITTED its facts; a dropped Record would now be a permanent loss", id)
		}
	}

	second := &CompletionBackstop{}
	r2 := second.Pass(journal, stores, "execution-reconcile")
	if !r2.SweepComplete || r2.Emitted != 0 || r2.RootsVisited != 3 {
		t.Fatalf("second sweep = %+v, want a verifying visit of all 3 roots", r2)
	}
	for _, id := range rootIDs {
		root, err := backing.Get(id)
		if err != nil {
			t.Fatal(err)
		}
		if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
			t.Fatalf("verified-converged root %s not stamped", id)
		}
	}

	stepListsBefore := store.stepLists
	third := &CompletionBackstop{}
	r3 := third.Pass(journal, stores, "execution-reconcile")
	if !r3.SweepComplete || r3.Emitted != 0 || r3.RootsSkippedConverged != 3 {
		t.Fatalf("third sweep = %+v, want 3 stamped roots skipped", r3)
	}
	if store.stepLists != stepListsBefore {
		t.Fatalf("third sweep issued %d per-root step listing(s) for stamped roots, want 0", store.stepLists-stepListsBefore)
	}
}

// TestCompletionBackstopFreshBackstopDoesNotStampAnEmptyStepListing: a store
// wedge that answers empty-with-nil must not vacuously prove convergence. An
// empty listing is confirmed only by the previous sweep of the same backstop,
// so a fresh backstop, which is what every one-shot pass starts, never stamps
// a root from one.
func TestCompletionBackstopFreshBackstopDoesNotStampAnEmptyStepListing(t *testing.T) {
	backing := beads.NewMemStore()
	root := mustCreateProjectionRoot(t, backing, "")
	closed := "closed"
	if err := backing.Update(root.ID, beads.UpdateOpts{Status: &closed}); err != nil {
		t.Fatal(err)
	}
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: backing}}

	for range 2 {
		(&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile")
	}
	after, err := backing.Get(root.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] != "" {
		t.Fatal("a root with ZERO listed steps was stamped converged; an empty listing proves nothing")
	}
}

// seedStaleStampedRoot converges and stamps one closed root, then performs
// incident surgery on it: its step is hand-reopened and re-closed under a NEW
// session id, a new emittable fact key the journal lacks. It returns the
// backing store, the journal, the root ID and the step ID.
func seedStaleStampedRoot(t *testing.T) (beads.Store, *events.Fake, string, string) {
	t.Helper()
	backing, rootIDs, stepIDs := closedCompletionCorpus(t, 1)
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: backing}}
	// First sweep emits the facts; the second reads them back and stamps.
	for range 2 {
		(&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile")
	}
	root, err := backing.Get(rootIDs[0])
	if err != nil || root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
		t.Fatalf("seed stamping failed: %v", err)
	}
	open, closed := "open", "closed"
	if err := backing.Update(stepIDs[0], beads.UpdateOpts{Status: &open}); err != nil {
		t.Fatal(err)
	}
	if err := backing.Update(stepIDs[0], beads.UpdateOpts{
		Status:   &closed,
		Metadata: map[string]string{beadmeta.SessionIDMetadataKey: "gcs-resurrected"},
	}); err != nil {
		t.Fatal(err)
	}
	return backing, journal, rootIDs[0], stepIDs[0]
}

// TestCompletionBackstopStaleStampHealsByDeltaPassOrOperatorClear pins the
// stamp's contract: it is terminal while the root stays closed, so a sweep of
// any reason skips a closed, stamped root even when step surgery left a fact
// owed. That residual is healed by the delta pass when an observed event names
// the root, or by an operator clearing the stamp.
func TestCompletionBackstopStaleStampHealsByDeltaPassOrOperatorClear(t *testing.T) {
	t.Run("sweep skips the closed stamped root", func(t *testing.T) {
		backing, journal, rootID, _ := seedStaleStampedRoot(t)
		stores := []beads.GraphStore{{Store: backing}}
		if r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile"); r.Emitted != 0 || r.RootsSkippedConverged != 1 || r.RootsVisited != 0 {
			t.Fatalf("sweep = %+v, want the closed, stamped root skipped", r)
		}
		root, err := backing.Get(rootID)
		if err != nil {
			t.Fatal(err)
		}
		if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
			t.Fatal("a sweep cleared the stamp of a root it skipped")
		}
	})

	t.Run("delta", func(t *testing.T) {
		backing, journal, rootID, stepID := seedStaleStampedRoot(t)
		stores := []beads.GraphStore{{Store: backing}}
		// The controller hands the delta pass a root an observed bead.closed or
		// execution.step_* event names, stamped or not.
		if emitted := (&CompletedFactIndex{}).ReconcileRoots(journal, stores, []string{rootID}, "execution-reconcile"); emitted != 1 {
			t.Fatalf("delta pass emitted %d fact(s), want the owed one", emitted)
		}
		assertResurrectedFact(t, journal, stepID)
		assertNotStamped(t, backing, rootID, "the delta pass emitted for a stamped root but left its stale stamp")
		assertSweepRestamps(t, backing, journal, rootID)
	})

	t.Run("operator", func(t *testing.T) {
		backing, journal, rootID, stepID := seedStaleStampedRoot(t)
		stores := []beads.GraphStore{{Store: backing}}
		// gc bd update <root> --unset-metadata gc.completion_facts_converged
		if err := backing.SetMetadata(rootID, beadmeta.CompletionFactsConvergedMetadataKey, ""); err != nil {
			t.Fatal(err)
		}
		if r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile"); r.Emitted != 1 || r.RootsVisited != 1 {
			t.Fatalf("sweep after the operator clear = %+v, want the root visited and the owed fact emitted", r)
		}
		assertResurrectedFact(t, journal, stepID)
		assertSweepRestamps(t, backing, journal, rootID)
	})
}

// assertResurrectedFact fails unless the journal holds exactly one completion
// fact for stepID under the re-closed session.
func assertResurrectedFact(t *testing.T, journal events.Provider, stepID string) {
	t.Helper()
	facts, err := journal.List(events.Filter{Type: events.ExecutionStepCompleted, Subject: stepID})
	if err != nil {
		t.Fatal(err)
	}
	resurrected := 0
	for _, fact := range facts {
		if fact.SessionID == "gcs-resurrected" {
			resurrected++
		}
	}
	if resurrected != 1 {
		t.Fatalf("completion facts for %s = %#v, want exactly one under session gcs-resurrected", stepID, facts)
	}
}

// assertSweepRestamps runs one sweep once the owed fact reads back from the
// journal and fails unless it emits nothing and re-stamps rootID.
func assertSweepRestamps(t *testing.T, backing beads.Store, journal events.Provider, rootID string) {
	t.Helper()
	stores := []beads.GraphStore{{Store: backing}}
	if r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile"); r.Emitted != 0 || r.RootsVisited != 1 {
		t.Fatalf("verifying sweep = %+v, want the root visited with nothing emitted", r)
	}
	root, err := backing.Get(rootID)
	if err != nil {
		t.Fatal(err)
	}
	if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
		t.Fatal("the verifying sweep did not re-stamp the healed root")
	}
}

// TestCompletionBackstopClearsStampWhenStampedRootReopens: the converged stamp's
// SOLE purpose is to let sweeps SKIP a root, so a stale stamp on a root that has
// REOPENED silently voids the backstop's recovery guarantee for it — a later
// dropped step-completion fact under that reopened root would never be
// re-emitted. A root can converge (closed + every fact journal-confirmed), get
// stamped, and then reopen (root.Status → open) while every step row stays
// closed (workflow re-drive/retry). Neither the stamp branch (needs !stamped)
// nor the OLD clear branch (no root.Status term) fired for that shape, and the
// cadence filter skipped the still-stamped root outright — so the stamp survived
// for the rest of the process lifetime AND across reboots. Every sweep must
// revisit the reopened root and clear its stamp.
func TestCompletionBackstopClearsStampWhenStampedRootReopens(t *testing.T) {
	// seedReopenedStampedRoot returns a store whose single root has been stamped
	// converged and then reopened with every step row still closed. It returns
	// the SAME journal the stamping used, so every step-completion fact is
	// already journal-confirmed on the healing pass: emittedForRoot==0 and
	// unconfirmedForRoot==0, leaving the reopened root.Status as the ONLY thing
	// that can clear the stamp. A fresh/empty journal would re-emit the facts and
	// clear via emittedForRoot>0, masking the exact regression under test.
	seedReopenedStampedRoot := func(t *testing.T) (beads.Store, *events.Fake, string) {
		t.Helper()
		backing, rootIDs, _ := closedCompletionCorpus(t, 1)
		journal := events.NewFake()
		stores := []beads.GraphStore{{Store: backing}}
		// First sweep emits the facts; the second reads them back and stamps.
		for range 2 {
			(&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile")
		}
		root, err := backing.Get(rootIDs[0])
		if err != nil || root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
			t.Fatalf("seed stamping failed: %v", err)
		}
		// The converged, stamped root REOPENS while every step row stays closed.
		open := "open"
		if err := backing.Update(rootIDs[0], beads.UpdateOpts{Status: &open}); err != nil {
			t.Fatal(err)
		}
		return backing, journal, rootIDs[0]
	}

	t.Run("cadence sweep heals a reopened stamped root", func(t *testing.T) {
		backing, journal, rootID := seedReopenedStampedRoot(t)
		stores := []beads.GraphStore{{Store: backing}}
		r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile")
		if r.Emitted != 0 {
			t.Fatalf("cadence sweep = %+v, want no re-emit (facts already confirmed); the test must isolate the reopened-root.Status clear", r)
		}
		if r.RootsSkippedConverged != 0 || r.RootsVisited != 1 {
			t.Fatalf("cadence sweep = %+v, want the reopened root VISITED, not skipped as converged", r)
		}
		assertNotStamped(t, backing, rootID, "a cadence sweep left a STALE stamp on a reopened root; the backstop now permanently skips it")
	})
}

// TestCompletionBackstopDoesNotStampLiveRoots: an open root can still grow and
// close steps, so it is revisited every sweep.
func TestCompletionBackstopDoesNotStampLiveRoots(t *testing.T) {
	backing, rootIDs, _ := completionCorpus(t, 1)
	store := &sweepCountingGraphStore{Store: backing}
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: store}}

	for i := range 3 {
		r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile")
		if r.RootsVisited != 1 || r.RootsSkippedConverged != 0 {
			t.Fatalf("sweep %d = %+v, want the live root revisited every sweep", i, r)
		}
	}
	root, err := backing.Get(rootIDs[0])
	if err != nil {
		t.Fatal(err)
	}
	if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] != "" {
		t.Fatal("an OPEN root was stamped converged; its steps can still change")
	}
}

// TestCompletionBackstopHoldsRootListForOneSweep: the chunked sweep used to
// re-list and re-sort every store's full root set on every chunk — O(roots^2)
// listing work per sweep. One sweep pays one root listing per store.
func TestCompletionBackstopHoldsRootListForOneSweep(t *testing.T) {
	backing, _, _ := completionCorpus(t, 5)
	store := &sweepCountingGraphStore{Store: backing}
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: store}}
	backstop := &CompletionBackstop{ChunkSize: 2}

	chunks := 0
	for {
		result := backstop.Pass(journal, stores, "execution-reconcile")
		chunks++
		if result.SweepComplete {
			break
		}
		if chunks > 10 {
			t.Fatal("sweep never completed")
		}
	}
	if chunks < 3 {
		t.Fatalf("5 roots at chunk 2 took %d chunk(s); not exercising chunking", chunks)
	}
	if store.rootLists != 1 {
		t.Fatalf("a %d-chunk sweep issued %d root listing(s), want 1 — the root list must be held for the sweep", chunks, store.rootLists)
	}
}

// TestCompletionBackstopDoesNotStampFromAnUnconfirmedPhantom reuses ONE backstop
// across sweeps — exactly as the lane does (completions_lane.go allocates it
// outside the sweep loop) — against a journal that permanently drops the owed
// fact's Record. Each emitting pass add()s a key the journal never received; on
// the OLD code the retained phantom made the SECOND sweep read has(key)=true,
// emittedForRoot==0, and STAMP the root converged, permanently masking the lost
// close (every later cadence sweep then skips the stamped root). The fix records
// a self-add()ed key as UNCONFIRMED, so the start-of-sweep re-derivation purges
// it and the owed fact is re-attempted every sweep instead of masked — and no
// unconfirmed witness is ever allowed to stamp the root.
func TestCompletionBackstopDoesNotStampFromAnUnconfirmedPhantom(t *testing.T) {
	backing, rootIDs, stepIDs := closedCompletionCorpus(t, 1)
	journal := &droppingJournal{Provider: events.NewFake(), dropSubject: stepIDs[0]}
	stores := []beads.GraphStore{{Store: backing}}

	// One long-lived backstop, reused across every sweep below.
	backstop := &CompletionBackstop{}

	// Every sweep must RE-ATTEMPT the dropped fact (Emitted 1) and must never
	// stamp the root: the only witness is this process's own unconfirmed add,
	// which the journal never received. On the old code the second sweep emits 0
	// and stamps — this loop fails there and passes after the fix.
	for sweep := 1; sweep <= 3; sweep++ {
		r := backstop.Pass(journal, stores, "execution-reconcile")
		if r.Emitted != 1 {
			t.Fatalf("sweep %d = %+v, want the dropped fact re-attempted (Emitted 1); a stamp/skip here masks the lost close", sweep, r)
		}
		assertNotStamped(t, backing, rootIDs[0], "a root whose only witness is an unconfirmed phantom was stamped converged; the dropped close is now a permanent loss")
	}
	if journal.dropped != 3 {
		t.Fatalf("journal dropped %d record(s) over 3 sweeps, want 3 — the fixture is not exercising the drop each pass", journal.dropped)
	}
}

// wedgedStepListingStore answers every per-root step listing empty-with-nil
// while wedged, the failure the empty-listing guard exists for. Root listings
// and every other read pass through, so the sweep still finds the root.
type wedgedStepListingStore struct {
	beads.Store
	wedged bool
}

func (s *wedgedStepListingStore) ListByMetadata(filter map[string]string, limit int, opts ...beads.QueryOpt) ([]beads.Bead, error) {
	if _, ok := filter[beadmeta.RootBeadIDMetadataKey]; ok && s.wedged {
		return nil, nil
	}
	return s.Store.ListByMetadata(filter, limit, opts...)
}

// assertStamped fails unless the root carries a converged stamp.
func assertStamped(t *testing.T, store beads.Store, rootID, msg string) {
	t.Helper()
	root, err := store.Get(rootID)
	if err != nil {
		t.Fatal(err)
	}
	if root.Metadata[beadmeta.CompletionFactsConvergedMetadataKey] == "" {
		t.Fatalf("%s: root %s is not stamped converged", msg, rootID)
	}
}

func closeTestBead(t *testing.T, store beads.Store, id string) {
	t.Helper()
	closed := "closed"
	if err := store.Update(id, beads.UpdateOpts{Status: &closed}); err != nil {
		t.Fatalf("close %s: %v", id, err)
	}
}

// stepLessRootShapes seeds the two kinds of closed graph.v2 root whose step
// listing holds no step rows: one whose member rows are gone, and one whose
// members carry gc.step_ref but no gc.step_id, so none of them is a step.
var stepLessRootShapes = []struct {
	name string
	seed func(t *testing.T, store beads.Store) string
}{
	{"no member rows", func(t *testing.T, store beads.Store) string {
		root := mustCreateProjectionRoot(t, store, "")
		closeTestBead(t, store, root.ID)
		return root.ID
	}},
	{"members without a step id", func(t *testing.T, store beads.Store) string {
		root := mustCreateProjectionRoot(t, store, "")
		member := mustCreateProjectionBead(t, store, beads.Bead{Metadata: map[string]string{
			beadmeta.RootBeadIDMetadataKey: root.ID,
			beadmeta.StepRefMetadataKey:    "mol-example.build",
		}})
		closeTestBead(t, store, member.ID)
		closeTestBead(t, store, root.ID)
		return root.ID
	}},
}

// TestCompletionBackstopConvergesAClosedRootWithNoSteps: a closed root whose
// listing holds no step rows has no completion fact to emit, now or later. One
// empty listing cannot tell it from a wedged store, so the root converges when
// the next sweep of the same backstop lists it empty too. From then on every
// sweep skips it, a restart's first sweep included, and a delta pass that lists
// it empty again keeps the stamp: an empty answer is no evidence against it.
func TestCompletionBackstopConvergesAClosedRootWithNoSteps(t *testing.T) {
	for _, shape := range stepLessRootShapes {
		t.Run(shape.name, func(t *testing.T) {
			backing := beads.NewMemStore()
			rootID := shape.seed(t, backing)
			store := &sweepCountingGraphStore{Store: backing}
			journal := events.NewFake()
			stores := []beads.GraphStore{{Store: store}}
			// One backstop across sweeps, as the completions lane holds it.
			backstop := &CompletionBackstop{}

			if r := backstop.Pass(journal, stores, "execution-reconcile"); r.RootsVisited != 1 || r.Emitted != 0 {
				t.Fatalf("first sweep = %+v, want the root visited with nothing to emit", r)
			}
			assertNotStamped(t, backing, rootID, "one empty listing stamped the root")

			if r := backstop.Pass(journal, stores, "execution-reconcile"); r.RootsVisited != 1 {
				t.Fatalf("second sweep = %+v, want the root visited", r)
			}
			assertStamped(t, backing, rootID, "a closed root listed empty on two consecutive sweeps")

			stepLists := store.stepLists
			if r := backstop.Pass(journal, stores, "execution-reconcile"); r.RootsVisited != 0 || r.RootsSkippedConverged != 1 {
				t.Fatalf("third sweep = %+v, want the converged root skipped", r)
			}
			if store.stepLists != stepLists {
				t.Fatalf("third sweep issued %d step listing(s) for a converged root, want 0", store.stepLists-stepLists)
			}

			// A restart starts a fresh backstop, and its first sweep skips the
			// converged root as every other sweep does.
			if r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile"); r.RootsVisited != 0 || r.RootsSkippedConverged != 1 {
				t.Fatalf("first sweep after a restart = %+v, want the converged root skipped", r)
			}
			if store.stepLists != stepLists {
				t.Fatalf("the first sweep after a restart issued %d step listing(s) for a converged root, want 0", store.stepLists-stepLists)
			}
			assertStamped(t, backing, rootID, "a sweep cleared the stamp of a root it skipped")

			var delta CompletedFactIndex
			delta.ReconcileRoots(journal, stores, []string{rootID}, "execution-reconcile")
			assertStamped(t, backing, rootID, "a delta pass cleared the stamp on an empty listing")
		})
	}
}

// TestCompletedFactIndexNeverStampsAClosedRootWithNoSteps: the delta pass keeps
// no record of empty listings, so the empty listings it reads stamp nothing,
// however often the journal names the root.
func TestCompletedFactIndexNeverStampsAClosedRootWithNoSteps(t *testing.T) {
	backing := beads.NewMemStore()
	rootID := stepLessRootShapes[0].seed(t, backing)
	stores := []beads.GraphStore{{Store: backing}}
	journal := events.NewFake()
	var delta CompletedFactIndex
	for range 3 {
		delta.ReconcileRoots(journal, stores, []string{rootID}, "execution-reconcile")
	}
	assertNotStamped(t, backing, rootID, "a delta pass stamped a root from an empty listing")
}

// TestCompletionBackstopNeverStampsARootWithStepsFromOneEmptyListing: a wedged
// store answers a root's step listing empty-with-nil on every other sweep. The
// root has an open step, so its healthy listings never converge it, and an
// empty listing between two healthy ones must not stamp it either. Only empty
// listings on consecutive sweeps confirm each other.
func TestCompletionBackstopNeverStampsARootWithStepsFromOneEmptyListing(t *testing.T) {
	backing := beads.NewMemStore()
	root := mustCreateProjectionRoot(t, backing, "")
	mustCreateProjectionStep(t, backing, "gcg-open-step", root.ID, "build", "[]")
	closeTestBead(t, backing, root.ID)
	store := &wedgedStepListingStore{Store: backing}
	journal := events.NewFake()
	stores := []beads.GraphStore{{Store: store}}
	backstop := &CompletionBackstop{}

	for sweep := 1; sweep <= 6; sweep++ {
		store.wedged = sweep%2 == 0
		if r := backstop.Pass(journal, stores, "execution-reconcile"); r.RootsVisited != 1 {
			t.Fatalf("sweep %d = %+v, want the root visited", sweep, r)
		}
		assertNotStamped(t, backing, root.ID, fmt.Sprintf("sweep %d (wedged=%v)", sweep, store.wedged))
	}
}

// seedTwoSweepWedgeStamp returns a closed root whose one closed step still owes
// its completion fact, stamped by one backstop's two consecutive sweeps while
// the store answered every step listing empty. The returned store answers them
// again.
func seedTwoSweepWedgeStamp(t *testing.T) (beads.Store, *events.Fake, string) {
	t.Helper()
	backing, rootIDs, _ := closedCompletionCorpus(t, 1)
	wedged := &wedgedStepListingStore{Store: backing, wedged: true}
	journal := events.NewFake()
	backstop := &CompletionBackstop{}
	for range 2 {
		backstop.Pass(journal, []beads.GraphStore{{Store: wedged}}, "execution-reconcile")
	}
	assertStamped(t, backing, rootIDs[0], "seed: two wedged sweeps")
	return backing, journal, rootIDs[0]
}

// TestCompletionBackstopTwoSweepWedgeStampHealsByDeltaPassOrStampClear: empty
// listings on two consecutive sweeps stamp a closed root, which is wrong when a
// wedge outlasted both sweeps and the root's step still owes its fact. No sweep
// re-checks a closed, stamped root, a restart's first sweep included, so the
// stamp stands once the store answers again. It heals as any stale stamp does:
// by the delta pass when an observed event names the root, or by clearing the
// stamp.
func TestCompletionBackstopTwoSweepWedgeStampHealsByDeltaPassOrStampClear(t *testing.T) {
	t.Run("a restart's first sweep skips the stamped root", func(t *testing.T) {
		backing, journal, rootID := seedTwoSweepWedgeStamp(t)
		store := &sweepCountingGraphStore{Store: backing}
		if r := (&CompletionBackstop{}).Pass(journal, []beads.GraphStore{{Store: store}}, "execution-reconcile"); r.Emitted != 0 || r.RootsVisited != 0 || r.RootsSkippedConverged != 1 {
			t.Fatalf("first sweep after a restart = %+v, want the stamped root skipped with nothing emitted", r)
		}
		if store.stepLists != 0 {
			t.Fatalf("the first sweep after a restart issued %d step listing(s) for the stamped root, want 0", store.stepLists)
		}
		assertStamped(t, backing, rootID, "a sweep cleared the stamp of a root it skipped")
	})

	t.Run("delta", func(t *testing.T) {
		backing, journal, rootID := seedTwoSweepWedgeStamp(t)
		stores := []beads.GraphStore{{Store: backing}}
		if emitted := (&CompletedFactIndex{}).ReconcileRoots(journal, stores, []string{rootID}, "execution-reconcile"); emitted != 1 {
			t.Fatalf("delta pass emitted %d fact(s), want the owed one", emitted)
		}
		assertNotStamped(t, backing, rootID, "the delta pass emitted for a stamped root but left its stamp")
		assertSweepRestamps(t, backing, journal, rootID)
	})

	t.Run("stamp clear", func(t *testing.T) {
		backing, journal, rootID := seedTwoSweepWedgeStamp(t)
		stores := []beads.GraphStore{{Store: backing}}
		// gc bd update <root> --unset-metadata gc.completion_facts_converged
		if err := backing.SetMetadata(rootID, beadmeta.CompletionFactsConvergedMetadataKey, ""); err != nil {
			t.Fatal(err)
		}
		if r := (&CompletionBackstop{}).Pass(journal, stores, "execution-reconcile"); r.Emitted != 1 || r.RootsVisited != 1 {
			t.Fatalf("sweep after the stamp clear = %+v, want the root visited and the owed fact emitted", r)
		}
		assertSweepRestamps(t, backing, journal, rootID)
	})
}

// TestCompletionBackstopRestartSweepLeavesConvergedRootsUntouched: a city start
// runs its first sweep on a fresh backstop, whatever the sweep's reason. Over
// closed, stamped roots that sweep lists the roots and nothing more. It lists no
// root's steps, emits no completion fact and makes no store write, even when its
// journal no longer holds the roots' facts, as when they closed before the
// journal's retained window.
func TestCompletionBackstopRestartSweepLeavesConvergedRootsUntouched(t *testing.T) {
	const n = 3
	backing, rootIDs, _ := closedCompletionCorpus(t, n)
	converging := &CompletionBackstop{}
	journal := events.NewFake()
	// The first sweep emits every fact, and the second reads them back and stamps.
	for range 2 {
		converging.Pass(journal, []beads.GraphStore{{Store: backing}}, "execution-reconcile")
	}
	for _, id := range rootIDs {
		assertStamped(t, backing, id, "seed: two sweeps")
	}

	retained := events.NewFake()
	recorder := beadstest.NewOpRecordingStore(backing)
	r := (&CompletionBackstop{}).Pass(retained, []beads.GraphStore{{Store: recorder}}, "execution-reconcile")
	if !r.SweepComplete || r.RootsVisited != 0 || r.RootsSkippedConverged != n || r.Emitted != 0 {
		t.Errorf("first sweep after a restart = %+v, want %d converged roots skipped and nothing visited or emitted", r, n)
	}
	for _, op := range recorder.Ops() {
		switch op.Kind {
		case beadstest.OpList:
			if root := op.Query.Metadata[beadmeta.RootBeadIDMetadataKey]; root != "" {
				t.Errorf("the first sweep after a restart listed the steps of converged root %s", root)
			}
		case beadstest.OpGet, beadstest.OpReady, beadstest.OpGetLocalString, beadstest.OpPing,
			beadstest.OpDepList, beadstest.OpDepListBatch, beadstest.OpDepMetadata:
		default:
			t.Errorf("the first sweep after a restart made a %s write to bead %q", op.Kind, op.ID)
		}
	}
	recorded, err := retained.List(events.Filter{})
	if err != nil {
		t.Fatal(err)
	}
	if len(recorded) != 0 {
		t.Fatalf("the first sweep after a restart recorded %d event(s), want none", len(recorded))
	}
}
