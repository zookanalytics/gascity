# The correctness check in this repository

This repository is a fork of gascity, and some of its changes carry upstream's
code unchanged: a port of an upstream gascity pull request or commit, merged
upstream or still open there, and a patch under `third_party/patches/` that
carries a fix from a dependency's upstream, such as beads. A carried change
stays upstream's change, so that the sync that brings upstream's own copy
replaces it cleanly. The fork's rule for local patches holds a carried fix to
that: it "does not diverge from a fix upstream already has in flight"
(gc-toolkit `docs/fork-patching.md`, "When to local-patch"). The lines such a
change carries are not rewritten here.

The correctness method's rules and grades apply to carried lines as they
stand. This page says which lines are carried and what the method's grades
make of that fact.

## Which lines are carried

A change that carries upstream's code names its upstream source in its PR
summary or its commit message. Read that source's diff and compare it with the
change:

- An upstream gascity pull request: `gh pr diff <number> --repo gastownhall/gascity`.
- An upstream gascity commit:
  `gh api repos/gastownhall/gascity/commits/<sha> -H 'Accept: application/vnd.github.diff'`.
- A patch under `third_party/patches/`: the dependency's pull request, such as
  `gh pr diff <number> --repo gastownhall/beads`, against the patch's hunks.

Text that the upstream diff has word for word is carried, even where a port
wraps a comment's lines differently to fit the fork's surrounding text. Text
that differs from it, or that it does not have, is the change's own, and so is
every line of a change that names no upstream source. A change that says it
carries upstream unchanged where the comparison shows a difference makes a
claim the Scope claims angle finds.

## A finding on carried lines

A finding on carried lines whose only fix rewrites them, in code or in a
comment, has no fix this change can make, because the rewrite makes the
carried fix diverge from upstream's. The sync that takes upstream's own change
replaces those lines with what upstream has then, and from that sync on they
are upstream's own code. The finding's failure needs an edit before that sync,
to the carried lines or to the code a carried comment retells, so the method's
grades read it as a P2 at most. Grade it so, ask for no code, and say in its
message that the fix is upstream's to make and goes with the offer of this fix
upstream (gc-toolkit `docs/fork-patching.md`, "Offering a fix upstream").

That covers:

- A copy that the Cross-file trace finds among carried sites. No one
  definition can serve those sites in this tree, so the copy rule's P1 does not
  apply.
- A carried comment that breaks a Comments rule or a work-quality standard,
  such as one that retells what another file's code decides.

## What still blocks

- A defect in a line the change wrote itself, judged by the method in full.
  That includes a line the fork adds inside a carried file, such as a fork-side
  adaptation or a sentence added to an upstream comment.
- A carried line that fails on this tree as merged, such as a wrong result, a
  crash, lost data, or a broken caller that only the fork has. Its fix is not a
  rewrite of upstream's lines: it is a fork-side change around them, upstream's
  own fix for the defect carried as well, or not carrying the change.
