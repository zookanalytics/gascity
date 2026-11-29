package main

// A configured named session's seat on the work-progress ladder. A named
// session reads its hook only in a turn: at launch, when someone types, or
// when a nudge arrives. So a bead assigned to it, or routed to its template,
// waits for its next turn unless something gives an idle session one. For
// such a seat the ladder paces only that work, ready and unclaimed
// (workladder.KindReady), and only nudges about it: the seat holds no
// trigger, its claims are neither released nor recycled, and its turns are
// not read, so no rate-limit episode restarts it fresh. The session and its
// conversation are not the controller's to restart.

import (
	"slices"
	"strings"

	"github.com/gastownhall/gascity/internal/beadmeta"
	"github.com/gastownhall/gascity/internal/beads"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/readywork"
	"github.com/gastownhall/gascity/internal/workladder"
)

// ladderPoolSeat reports whether row is paced as a pool seat: pool-managed,
// or a canonical-singleton pool seat a configured named session took over
// (isCollapsedCanonicalSingletonPoolBead).
func ladderPoolSeat(cfg *config.City, row beads.Bead) bool {
	return strings.TrimSpace(row.Metadata["pool_managed"]) == "true" || isCollapsedCanonicalSingletonPoolBead(cfg, row)
}

// ladderNamedSeat reports whether row, a session row ladderSeat admits, is a
// configured named session's seat: flagged configured_named_session, backed by
// an agent cfg configures, and not a pool seat.
func ladderNamedSeat(cfg *config.City, row beads.Bead) bool {
	return !ladderPoolSeat(cfg, row) && isNamedSessionBead(row) &&
		findAgentByTemplate(cfg, normalizedSessionTemplate(row, cfg)) != nil
}

// ladderNamedWork is the pass's work for named seats, read once from the
// planner's allocation summary.
type ladderNamedWork struct {
	// assigned is the summary's assigned work, with the store ref each row
	// was read under and whether the summary holds it ready.
	assigned []ladderNamedRow
	// ready is the ready work assigned to named sessions, read whatever
	// claims they hold (namedAssignedReadyWork).
	ready []namedAssignedWork
	// routed is the ready work routed to named sessions' templates.
	routed []namedRoutedWork
}

// ladderNamedRow is one assigned-work row of the summary.
type ladderNamedRow struct {
	bead     beads.Bead
	storeRef string
	ready    bool
	// leg is the store the summary read the row under, as a leg of the
	// reader the hook's crash-recovery tier reads a claim through
	// (claimBlocked).
	leg readywork.Leg
}

// newLadderNamedWork indexes s's work for the pass's named seats.
func newLadderNamedWork(s *allocSummary) ladderNamedWork {
	w := ladderNamedWork{ready: s.NamedAssigned, routed: s.NamedRouted}
	for i, b := range s.AssignedWork {
		r := ladderNamedRow{bead: b}
		if i < len(s.AssignedStoreRefs) {
			r.storeRef = s.AssignedStoreRefs[i]
		}
		if i < len(s.AssignedStores) {
			r.leg = readywork.Leg{Label: claimStoreRef(r.storeRef), Store: s.AssignedStores[i]}
		}
		r.ready = s.ReadyAssigned[storeScopedBeadKey{StoreRef: r.storeRef, ID: b.ID}]
		w.assigned = append(w.assigned, r)
	}
	return w
}

// namedReady is named seat row's outstanding work: each bead bd reports ready
// that is assigned to one of the row's current identities, or unassigned and
// routed to its template, and that its hook would serve it
// (hookServesNamedSeat). A bead read on two legs is one piece of work. The
// seat has none while it holds a claim its hook hands back before any ready
// work (hookResumesNamedClaim), so a nudge could not deliver the ready work.
// Its claims' blockers are read only when it has ready work.
func (p *ladderPass) namedReady(w ladderNamedWork, row beads.Bead) []ladderTarget {
	ids := currentSessionAssigneeIdentities(row)
	var ts []ladderTarget
	seen := make(map[string]bool)
	add := func(b beads.Bead, storeRef string) {
		if seen[b.ID] || !hookServesNamedSeat(b, ids) {
			return
		}
		seen[b.ID] = true
		ts = append(ts, ladderTarget{
			work:    workladder.Work{Key: workladder.ClaimKey{Store: claimStoreRef(storeRef), Bead: b.ID}, Kind: workladder.KindReady},
			recheck: p.readyRecheck(row, b.ID),
		})
	}
	assignedOpen := func(b beads.Bead) bool {
		return strings.EqualFold(strings.TrimSpace(b.Status), "open") && slices.Contains(ids, strings.TrimSpace(b.Assignee))
	}
	for _, r := range w.assigned {
		if r.ready && assignedOpen(r.bead) {
			add(r.bead, r.storeRef)
		}
	}
	for _, r := range w.ready {
		if assignedOpen(r.Bead) {
			add(r.Bead, r.StoreRef)
		}
	}
	template := normalizedSessionTemplate(row, p.cfg)
	for _, r := range w.routed {
		if r.Template == template {
			add(r.Bead, r.StoreRef)
		}
	}
	if len(ts) == 0 {
		return nil
	}
	for _, r := range w.assigned {
		if p.hookResumesNamedClaim(r, ids) {
			return nil
		}
	}
	return ts
}

// hookServesNamedSeat reports whether the hook of the named seat whose current
// identities are ids would serve it b, by the row filters every claim tier of
// the generated work query applies (internal/config's workquery.go): b is no
// mail, carries no active hold, and does not exclude the seat
// (gc.exclude_claimants).
func hookServesNamedSeat(b beads.Bead, ids []string) bool {
	return !hookClaimCandidateIsMessage(b) && !beadmeta.HasActiveHold(b.Labels) && !beadmeta.ExcludesClaimant(b.Metadata, ids...)
}

// hookResumesNamedClaim reports whether r is a claim the work query's
// crash-recovery tier hands back, before any ready work, to the named seat
// whose current identities are ids: in_progress under one of them, a row its
// hook serves (hookServesNamedSeat), no graph.v2 workflow root, which that
// tier defers so the workflow's next step is served, and with no open blocker
// (claimBlocked). A read that fails leaves the seat to its claim, as that
// tier does when its own read fails: the single-store tier serves the claim,
// and a federated read that fails serves nothing.
func (p *ladderPass) hookResumesNamedClaim(r ladderNamedRow, ids []string) bool {
	b := r.bead
	if !strings.EqualFold(strings.TrimSpace(b.Status), "in_progress") || !slices.Contains(ids, strings.TrimSpace(b.Assignee)) ||
		!hookServesNamedSeat(b, ids) || isGraphWorkflowAnchor(b) {
		return false
	}
	if r.leg.Store == nil {
		return true
	}
	blocked, listed, err := p.claimBlocked(r)
	return err != nil || listed && !blocked
}

// claimBlocked reports whether claim r has a blocker that is not closed, as
// readywork's in_progress read resolves r's blocked_by for the crash-recovery
// tier, and listed, whether that read still holds r in_progress under its
// assignee. On a split city r is read over the ready legs the demand gate
// reads (crossStoreGateLegs), as `gc ready` reads it there: each blocker is
// judged from every copy the legs hold, an "external:<id>" target is the
// bead <id>, and a target no store holds blocks. Elsewhere r is read from its
// own store alone, as the tier's per-store read reads it, and neither an
// "external:" target nor one that store does not hold blocks.
func (p *ladderPass) claimBlocked(r ladderNamedRow) (blocked, listed bool, err error) {
	legs := crossStoreGateLegs(p.env.CityPath, p.env.Cfg, p.env.CityStore, p.env.RigStores, p.env.SuspendedRigPaths)
	if legs == nil {
		legs = []readywork.Leg{r.leg}
	}
	rows, err := readywork.ReadContext(p.ctx, legs, readywork.Query{Status: readywork.StatusInProgress, Assignee: strings.TrimSpace(r.bead.Assignee)})
	if err != nil {
		return false, false, err
	}
	for _, row := range rows {
		if row.ID != r.bead.ID {
			continue
		}
		// Every status but closed blocks, as the serve gate reads blocked_by
		// (internal/config's openBlockerCountJQ).
		return slices.ContainsFunc(row.BlockedBy, func(b readywork.ReadyBeadBlocker) bool {
			return !strings.EqualFold(b.Status, readywork.StatusClosed)
		}), true, nil
	}
	return false, false, nil
}

// isGraphWorkflowAnchor reports whether b is a graph.v2 workflow root, which
// the hook's crash-recovery tier defers so its session's ready tiers can serve
// the workflow's next step.
func isGraphWorkflowAnchor(b beads.Bead) bool {
	return strings.TrimSpace(b.Metadata[beadmeta.KindMetadataKey]) == beadmeta.KindWorkflow &&
		strings.TrimSpace(b.Metadata[beadmeta.FormulaContractMetadataKey]) == beadmeta.FormulaContractGraphV2
}

// readyRecheck re-reads ready work id live, before a nudge about it: still
// open, a row its hook serves (hookServesNamedSeat), and assigned to one of
// named seat row's current identities, or unassigned and still routed to its
// template. A read that fails holds; anything else clears.
func (p *ladderPass) readyRecheck(row beads.Bead, id string) func() backstopResolution {
	return func() backstopResolution {
		b, found, err := p.env.WorkLegs.readLive(id)
		switch {
		case err != nil:
			return backstopResolutionHold
		case !found || !p.stillReadyFor(row, b):
			return backstopResolutionClear
		}
		return backstopResolutionOutstanding
	}
}

// stillReadyFor reports whether b, read live, is still work for named seat
// row to claim.
func (p *ladderPass) stillReadyFor(row beads.Bead, b beads.Bead) bool {
	ids := currentSessionAssigneeIdentities(row)
	if !strings.EqualFold(strings.TrimSpace(b.Status), "open") || !hookServesNamedSeat(b, ids) {
		return false
	}
	if assignee := strings.TrimSpace(b.Assignee); assignee != "" {
		return slices.Contains(ids, assignee)
	}
	_, servable := demandServableForTemplates(p.cfg, b, map[string]struct{}{normalizedSessionTemplate(row, p.cfg): {}})
	return servable
}
