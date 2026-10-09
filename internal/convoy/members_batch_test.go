package convoy

import (
	"reflect"
	"testing"

	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/beads/beadstest"
)

// TestMembersInMatchesPerMemberGet is the correctness contract for the shared
// member read: for every convoy shape, MembersIn over a store that offers the
// batch read returns exactly the members that resolving each tracked member
// alone with a Get returns.
func TestMembersInMatchesPerMemberGet(t *testing.T) {
	backing := beads.NewMemStore()
	ids := seedMembershipShapes(t, backing)
	batched := MemberClasses{Convoy: beadstest.Work(&batchingStore{Store: backing})}
	alone := MemberClasses{Convoy: beadstest.Work(backing)}

	for _, includeClosed := range []bool{true, false} {
		for _, id := range ids {
			want := membersByGet(t, alone, id, includeClosed)
			got, err := MembersIn(batched, id, includeClosed)
			if err != nil {
				t.Fatalf("MembersIn(%s, includeClosed=%v): %v", id, includeClosed, err)
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("includeClosed=%v convoy %s:\n batched = %+v\n per-Get = %+v", includeClosed, id, got, want)
			}
		}
	}
}

// TestMembersShareOneBatchReadForTrackedMembers pins the read shape of the
// member reader on one class store: MembersIn reads each convoy's tracked
// members in one batch read. A member the batch read did not return, and the
// lone member of a convoy that tracks one, is read with Get, and no member is
// read both ways.
func TestMembersShareOneBatchReadForTrackedMembers(t *testing.T) {
	backing := beads.NewMemStore()
	ids := seedMembershipShapes(t, backing)
	trackedBy := map[string][]string{}
	for _, id := range ids {
		deps, err := backing.DepList(id, "down")
		if err != nil {
			t.Fatalf("DepList(%s): %v", id, err)
		}
		trackedBy[id] = trackedIDs(deps)
	}
	held := func(id string) bool {
		_, err := backing.Get(id)
		return err == nil
	}

	t.Run("MembersIn", func(t *testing.T) {
		spy := &batchingStore{Store: backing}
		var wantBatches [][]string
		var wantGets []string
		for _, id := range ids {
			if _, err := MembersIn(MemberClasses{Convoy: beadstest.Work(spy)}, id, true); err != nil {
				t.Fatalf("MembersIn(%s): %v", id, err)
			}
			members := trackedBy[id]
			switch {
			case len(members) == 1:
				wantGets = append(wantGets, members[0])
			case len(members) > 1:
				wantBatches = append(wantBatches, members)
				for _, m := range members {
					if !held(m) {
						wantGets = append(wantGets, m)
					}
				}
			}
		}
		if !reflect.DeepEqual(spy.batches, wantBatches) {
			t.Fatalf("batch reads = %v, want one per convoy tracking several members (%v)", spy.batches, wantBatches)
		}
		if !reflect.DeepEqual(spy.gets, wantGets) {
			t.Fatalf("Get calls = %v, want %v", spy.gets, wantGets)
		}
	})
}

// seedMembershipShapes seeds every convoy shape a member read must handle:
// tracked members, legacy parent-child children, a mix of the two, a dangling
// tracks edge, a convoy with no members, and an ephemeral tracked member. It
// returns the convoy ids.
func seedMembershipShapes(t *testing.T, store *beads.MemStore) []string {
	t.Helper()

	// Convoy A: two tracked members, one open, one closed.
	convoyA, _ := store.Create(beads.Bead{Title: "convoy A", Type: "convoy"})
	a1, _ := store.Create(beads.Bead{Title: "a1", Type: "task", Status: "open"})
	a2, _ := store.Create(beads.Bead{Title: "a2", Type: "task", Status: "open"})
	if err := store.Close(a2.ID); err != nil {
		t.Fatalf("close a2: %v", err)
	}
	trackOrFatal(t, store, convoyA.ID, a1.ID)
	trackOrFatal(t, store, convoyA.ID, a2.ID)

	// Convoy B: legacy parent-child children (ParentID), one open, one closed.
	convoyB, _ := store.Create(beads.Bead{Title: "convoy B", Type: "convoy"})
	b1, _ := store.Create(beads.Bead{Title: "b1", Type: "task", Status: "open", ParentID: convoyB.ID})
	b2, _ := store.Create(beads.Bead{Title: "b2", Type: "task", Status: "open", ParentID: convoyB.ID})
	if err := store.Close(b2.ID); err != nil {
		t.Fatalf("close b2: %v", err)
	}
	_ = b1

	// Convoy C: mix of a legacy child and a tracked member, plus a dangling
	// tracks edge to an id no bead backs.
	convoyC, _ := store.Create(beads.Bead{Title: "convoy C", Type: "convoy"})
	c1, _ := store.Create(beads.Bead{Title: "c1", Type: "task", Status: "open", ParentID: convoyC.ID})
	c2, _ := store.Create(beads.Bead{Title: "c2", Type: "task", Status: "open"})
	trackOrFatal(t, store, convoyC.ID, c2.ID)
	if err := store.DepAdd(convoyC.ID, "gc-nonexistent", TrackingDepType); err != nil {
		t.Fatalf("add dangling dep: %v", err)
	}
	_ = c1

	// Convoy D: no members at all.
	convoyD, _ := store.Create(beads.Bead{Title: "convoy D", Type: "convoy"})

	// Convoy E: an ephemeral (wisp-tier) tracked member. Members resolves each
	// member through a tier-blind Get, so the shared member read must return
	// the real bead here rather than the dangling placeholder a tier-filtered
	// read would leave.
	convoyE, _ := store.Create(beads.Bead{Title: "convoy E", Type: "convoy"})
	e1, _ := store.Create(beads.Bead{Title: "e1", Type: "task", Status: "open", Ephemeral: true})
	trackOrFatal(t, store, convoyE.ID, e1.ID)

	return []string{convoyA.ID, convoyB.ID, convoyC.ID, convoyD.ID, convoyE.ID}
}

// membersByGet resolves a convoy's members the way MembersIn's shared read must
// reproduce: each tracked member resolved alone with resolveMember.
func membersByGet(t *testing.T, classes MemberClasses, convoyID string, includeClosed bool) []beads.Bead {
	t.Helper()
	legacy, err := classes.Convoy.List(beads.ListQuery{ParentID: convoyID, IncludeClosed: includeClosed, Sort: beads.SortCreatedAsc})
	if err != nil {
		t.Fatalf("listing legacy children of %s: %v", convoyID, err)
	}
	deps, err := classes.Convoy.DepList(convoyID, "down")
	if err != nil {
		t.Fatalf("DepList(%s): %v", convoyID, err)
	}
	members, err := assembleMembers(legacy, deps, includeClosed, func(id string) (beads.Bead, error) {
		item, _, err := classes.resolveMember(id)
		return item, err
	})
	if err != nil {
		t.Fatalf("resolving members of %s one at a time: %v", convoyID, err)
	}
	return members
}

func trackOrFatal(t *testing.T, store beads.Store, convoyID, itemID string) {
	t.Helper()
	if err := TrackItemIn(MemberClasses{Convoy: beadstest.Work(store), Work: []beads.WorkStore{beadstest.Work(store)}}, convoyID, itemID); err != nil {
		t.Fatalf("TrackItem %s -> %s: %v", convoyID, itemID, err)
	}
}
