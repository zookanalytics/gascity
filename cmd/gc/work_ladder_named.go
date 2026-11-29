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
	// routed is the ready work routed to named sessions' templates.
	routed []namedRoutedWork
}

// ladderNamedRow is one assigned-work row of the summary.
type ladderNamedRow struct {
	bead     beads.Bead
	storeRef string
	ready    bool
}

// newLadderNamedWork indexes s's work for the pass's named seats.
func newLadderNamedWork(s *allocSummary) ladderNamedWork {
	w := ladderNamedWork{routed: s.NamedRouted}
	for i, b := range s.AssignedWork {
		ref := ""
		if i < len(s.AssignedStoreRefs) {
			ref = s.AssignedStoreRefs[i]
		}
		w.assigned = append(w.assigned, ladderNamedRow{bead: b, storeRef: ref, ready: s.ReadyAssigned[storeScopedBeadKey{StoreRef: ref, ID: b.ID}]})
	}
	return w
}

// namedReady is named seat row's outstanding work: each bead bd reports ready
// that is assigned to one of the row's current identities, or unassigned and
// routed to its template, and that its hook would serve it
// (hookServesNamedSeat). A bead read on two legs is one piece of work. The
// seat has none while it holds a claim its hook hands back before any ready
// work (hookResumesNamedClaim), so a nudge could not deliver the ready work.
func (p *ladderPass) namedReady(w ladderNamedWork, row beads.Bead) []ladderTarget {
	ids := currentSessionAssigneeIdentities(row)
	for _, r := range w.assigned {
		if hookResumesNamedClaim(r.bead, ids) {
			return nil
		}
	}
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
	for _, r := range w.assigned {
		if r.ready && strings.EqualFold(strings.TrimSpace(r.bead.Status), "open") && slices.Contains(ids, strings.TrimSpace(r.bead.Assignee)) {
			add(r.bead, r.storeRef)
		}
	}
	template := normalizedSessionTemplate(row, p.cfg)
	for _, r := range w.routed {
		if r.Template == template {
			add(r.Bead, r.StoreRef)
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

// hookResumesNamedClaim reports whether b is a claim the work query's
// crash-recovery tier hands back, before any ready work, to the named seat
// whose current identities are ids: in_progress under one of them, a row its
// hook serves (hookServesNamedSeat), not blocked, and no graph.v2 workflow
// root, which that tier defers so the workflow's next step is served. Blocked
// is bd's readiness projection (Bead.IsBlocked), and a row that carries none
// reads as unblocked.
func hookResumesNamedClaim(b beads.Bead, ids []string) bool {
	return strings.EqualFold(strings.TrimSpace(b.Status), "in_progress") &&
		slices.Contains(ids, strings.TrimSpace(b.Assignee)) && hookServesNamedSeat(b, ids) &&
		(b.IsBlocked == nil || !*b.IsBlocked) && !isGraphWorkflowAnchor(b)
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
