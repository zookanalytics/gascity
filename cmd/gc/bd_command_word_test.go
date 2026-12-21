package main

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/bdflags"
)

// TestBdRelocatedClassVerbPlacesTheVerbAsBdDoes pins where the walker finds
// the verb and what it hands its callers: every token but the verb, in argv
// order, so a flag given in front of the verb reaches them as one given after
// it does. Each case that names a verb is one bd's own lookup resolves the same
// way under the pinned builds (TestBdCommandWordAtAgreesWithBdsLookup).
func TestBdRelocatedClassVerbPlacesTheVerbAsBdDoes(t *testing.T) {
	for _, tc := range []struct {
		name     string
		argv     string
		verb     string
		verbArgs string
		ok       bool
	}{
		{name: "verb first", argv: "list --json", verb: "list", verbArgs: "--json", ok: true},
		{name: "root flags in front", argv: "--json -C /d list --type=molecule", verb: "list", verbArgs: "--json -C /d --type=molecule", ok: true},
		{name: "root value flag inline", argv: "--db=/x/.beads list", verb: "list", verbArgs: "--db=/x/.beads", ok: true},
		{name: "root bool given false", argv: "--quiet=false ready", verb: "ready", verbArgs: "--quiet=false", ok: true},
		{name: "command flag inline in front", argv: "--type=molecule list --json", verb: "list", verbArgs: "--type=molecule --json", ok: true},
		{name: "command flag separated in front", argv: "--type molecule list", verb: "list", verbArgs: "--type molecule", ok: true},
		{name: "command shorthand in front", argv: "-t molecule list", verb: "list", verbArgs: "-t molecule", ok: true},
		{name: "command shorthand in front of ready", argv: "-n 5 ready", verb: "ready", verbArgs: "-n 5", ok: true},
		{name: "command bool inline in front", argv: "--ready=true list", verb: "list", verbArgs: "--ready=true", ok: true},
		{name: "show flags in front", argv: "--watch=true show mp-1", verb: "show", verbArgs: "--watch=true mp-1", ok: true},
		{name: "attached root shorthand", argv: "-C/tmp list --json", verb: "list", verbArgs: "-C/tmp --json", ok: true},
		{name: "alias as spelled", argv: "--current=false view mp-1", verb: "view", verbArgs: "--current=false mp-1", ok: true},
		{name: "a flag's value spells another command", argv: "--title list create x", verb: "create", verbArgs: "--title list x", ok: true},
		{name: "compound command keeps its later words", argv: "--json dep tree mp-1", verb: "dep", verbArgs: "--json tree mp-1", ok: true},
		{name: "a command that parses no flags", argv: "--json mail inbox", verb: "mail", verbArgs: "--json inbox", ok: true},
		{name: "a command bool swallows the verb", argv: "--include-infra list --type=molecule", verbArgs: "--include-infra list --type=molecule"},
		{name: "shorthand run takes the next token", argv: "-qC dir list", verbArgs: "-qC dir list"},
		{name: "show shorthand in front", argv: "-w show mp-1", verbArgs: "-w show mp-1"},
		{name: "lone dash in front", argv: "- list", verbArgs: "- list"},
		{name: "bad bool value", argv: "--json=maybe list", verbArgs: "--json=maybe list"},
		{name: "unknown flag", argv: "--bogus list", verbArgs: "--bogus list"},
		{name: "no command", argv: "--json", verbArgs: "--json"},
		{name: "empty", argv: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			argv := strings.Fields(tc.argv)
			verb, verbArgs, ok := bdRelocatedClassVerb(argv)
			if verb != tc.verb || ok != tc.ok || !slices.Equal(verbArgs, strings.Fields(tc.verbArgs)) {
				t.Fatalf("bdRelocatedClassVerb(%q) = %q, %q, %v; want %q, %q, %v",
					argv, verb, verbArgs, ok, tc.verb, strings.Fields(tc.verbArgs), tc.ok)
			}
		})
	}
}

// TestBdCommandWordAtAgreesWithBdsLookup holds the walker's two plain cases,
// the verb first and a run of root flags in front of it, to bd's own lookup:
// on every argv a pinned build accepts, they place the verb where
// bdCommandWordByLookup does.
func TestBdCommandWordAtAgreesWithBdsLookup(t *testing.T) {
	for _, argv := range []string{
		"list --json",
		"show mp-1 --watch",
		"--json list --type=molecule",
		"--json -C /d list",
		"-C /d --actor me ready",
		"--db=/x/.beads search crash",
		"--quiet=false ready -n 5",
		"-q -v list",
		"--help list",
		"--sandbox --readonly show mp-1",
		"--json dep tree mp-1",
		"--json mail inbox",
		"--json view mp-1",
		"--actor list show mp-1",
	} {
		args := strings.Fields(argv)
		want, wantOK := bdCommandWordByLookup(args)
		if !wantOK {
			t.Fatalf("no pinned build places a verb in %q; the case does not test the plain path", argv)
		}
		if got, ok := bdCommandWordAt(args); got != want || !ok {
			t.Errorf("bdCommandWordAt(%q) = %d, %v; bd's lookup places the verb at %d", argv, got, ok, want)
		}
	}
}

// TestBdRootFlagManifestsMatchThePinnedInventories pins the premise of
// bdCommandWordAt's plain path: each flag the root manifests name takes a value
// in every pinned build that declares it on its root exactly when
// GlobalValueFlags names it, so cobra's lookup steps over it as the walker does.
// A build that does not declare a flag rejects an argv carrying it.
func TestBdRootFlagManifestsMatchThePinnedInventories(t *testing.T) {
	values := bdflags.GlobalValueFlags()
	names := slices.Concat(slices.Collect(maps.Keys(values)), slices.Collect(maps.Keys(bdflags.GlobalBoolFlags())))
	for _, inv := range bdflags.Inventories() {
		root := inv.Command("")
		if root == nil {
			t.Fatalf("%s: no root command", inv.Name)
		}
		for _, name := range names {
			for _, f := range slices.Concat(root.Persistent, root.Local) {
				if name != "--"+f.Name && (f.Shorthand == "" || name != "-"+f.Shorthand) {
					continue
				}
				if f.TakesValue() != values[name] {
					t.Errorf("%s: root flag %s takes a value = %v, GlobalValueFlags names it = %v", inv.Name, name, f.TakesValue(), values[name])
				}
			}
		}
	}
}

// bdPlacements is a flag given after the verb, and the same flag given in
// front of the verb in each spelling bd runs the same way.
type bdPlacements struct {
	after  string
	before []string
}

// argvs returns every placement, the after-the-verb one first, as argvs.
func (p bdPlacements) argvs() [][]string {
	out := [][]string{strings.Fields(p.after)}
	for _, b := range p.before {
		out = append(out, strings.Fields(b))
	}
	return out
}

// TestRewriteBdWispTierArgsReadsAFlagBeforeTheVerb pins that the wisps-tier
// rewrite acts on a list filter given in front of `list` as on the filter
// given after it.
func TestRewriteBdWispTierArgsReadsAFlagBeforeTheVerb(t *testing.T) {
	for _, tc := range []struct {
		bdPlacements
		adds bool
	}{
		{bdPlacements{"list --type=molecule", []string{"--type=molecule list", "--type molecule list", "-t molecule list", "-t=molecule list"}}, true},
		{bdPlacements{"list --mol-type swarm", []string{"--mol-type=swarm list", "--mol-type swarm list"}}, true},
		{bdPlacements{"list --wisp-type=patrol", []string{"--wisp-type=patrol list", "--wisp-type patrol list"}}, true},
		{bdPlacements{"list --json --type=molecule", []string{"--type=molecule --json list", "-t molecule -C /d list --json"}}, true},
		{bdPlacements{"list --type=task", []string{"--type=task list", "-t task list"}}, false},
		{bdPlacements{"list --type=molecule --include-infra=true", []string{"--include-infra=true list --type=molecule", "--include-infra=true -t molecule list"}}, false},
	} {
		for _, args := range tc.argvs() {
			want := slices.Clone(args)
			if tc.adds {
				want = append(want, "--include-infra")
			}
			if got := rewriteBdWispTierArgs(slices.Clone(args)); !slices.Equal(got, want) {
				t.Errorf("rewriteBdWispTierArgs(%q) = %q, want %q", args, got, want)
			}
		}
	}
}

// TestRewriteBdReadyInternalArgsReadsAFlagBeforeTheVerb pins that the ready
// frontier's exclusions read a flag given in front of the verb as the flag
// given after it.
func TestRewriteBdReadyInternalArgsReadsAFlagBeforeTheVerb(t *testing.T) {
	const excludeType = "--exclude-type=" + sessionBeadType
	const excludeLabel = "--exclude-label=" + labelOrderTracking
	for _, tc := range []struct {
		bdPlacements
		adds []string
	}{
		{bdPlacements{"ready -n 5", []string{"-n 5 ready", "--limit=5 ready", "--limit 5 ready"}}, []string{excludeType, excludeLabel}},
		{bdPlacements{"ready --type=session", []string{"--type=session ready", "--type session ready", "-t session ready"}}, []string{excludeLabel}},
		{bdPlacements{"ready --label=order-tracking", []string{"--label=order-tracking ready", "--label order-tracking ready", "-l order-tracking ready"}}, []string{excludeType}},
		{bdPlacements{"ready --label-any exec,order-tracking", []string{"--label-any=exec,order-tracking ready", "--label-any exec,order-tracking ready"}}, []string{excludeType}},
		{bdPlacements{"ready --exclude-type=epic,session", []string{"--exclude-type=epic,session ready", "--exclude-type epic,session ready"}}, []string{excludeLabel}},
		{bdPlacements{"list --ready", []string{"--ready=true list"}}, []string{excludeType, excludeLabel}},
		{bdPlacements{"list --ready=false", []string{"--ready=false list"}}, nil},
		{bdPlacements{"list --ready --skip-labels", []string{"--skip-labels=true list --ready", "--ready=true --skip-labels=true list"}}, []string{excludeType}},
	} {
		for _, args := range tc.argvs() {
			want := append(slices.Clone(args), tc.adds...)
			if got := rewriteBdReadyInternalArgs(slices.Clone(args)); !slices.Equal(got, want) {
				t.Errorf("rewriteBdReadyInternalArgs(%q) = %q, want %q", args, got, want)
			}
		}
	}
}

// TestBdRelocatedClassGuardsReadAFlagBeforeTheVerb pins that, on a split city,
// the relocated-class guards judge a selector or a class flag given in front
// of the verb as the one given after it, and still forward the work-shaped
// twin.
func TestBdRelocatedClassGuardsReadAFlagBeforeTheVerb(t *testing.T) {
	split := splitCityConfig()
	for _, tc := range []struct {
		bdPlacements
		refuse bool
	}{
		{bdPlacements{"list --metadata-field gc.root_bead_id=gcg-abc123", []string{"--metadata-field=gc.root_bead_id=gcg-abc123 list", "--metadata-field gc.root_bead_id=gcg-abc123 list"}}, true},
		{bdPlacements{"search crash --metadata-field=gc.root_bead_id=gcg-abc123", []string{"--metadata-field=gc.root_bead_id=gcg-abc123 search crash", "-n 5 search crash --metadata-field=gc.root_bead_id=gcg-abc123"}}, true},
		{bdPlacements{"list --ready", []string{"--ready=true list", "--ready=true -C /d list"}}, true},
		{bdPlacements{"ready -n 5", []string{"-n 5 ready", "--limit=5 ready"}}, true},
		{bdPlacements{"list --metadata-field gc.root_bead_id=demo-abc", []string{"--metadata-field=gc.root_bead_id=demo-abc list", "--metadata-field gc.root_bead_id=demo-abc list"}}, false},
		{bdPlacements{"list --ready=false", []string{"--ready=false list"}}, false},
	} {
		for _, args := range tc.argvs() {
			if msg, refused := bdSQLRelocatedClassRefusal(split, args); refused != tc.refuse {
				t.Errorf("bdSQLRelocatedClassRefusal(%q) refused = %v, want %v (%s)", args, refused, tc.refuse, msg)
			}
		}
	}
	for _, tc := range []struct {
		bdPlacements
		refuse bool
	}{
		{bdPlacements{"create hello --type=message", []string{"--type=message create hello", "--type message create hello", "-t message create hello", "-t=message create hello"}}, true},
		{bdPlacements{"create hello --type=task", []string{"--type=task create hello", "--type task create hello", "-t task create hello"}}, false},
	} {
		for _, args := range tc.argvs() {
			if msg, refused := bdRelocatedClassCreateRefusal(split, "", args); refused != tc.refuse {
				t.Errorf("bdRelocatedClassCreateRefusal(%q) refused = %v, want %v (%s)", args, refused, tc.refuse, msg)
			}
		}
	}
}

// TestParseBdShowWatchArgsReadsAFlagBeforeTheVerb pins that gc serves `show
// --watch` with show's flags given in front of the verb as it does with them
// given after it, and leaves to bd what it leaves to bd either way.
func TestParseBdShowWatchArgsReadsAFlagBeforeTheVerb(t *testing.T) {
	for _, tc := range []struct {
		bdPlacements
		ok bool
	}{
		{bdPlacements{"show mp-1 --watch", []string{"--watch=true show mp-1"}}, true},
		{bdPlacements{"show mp-1 --watch --db /x", []string{"--watch=true --db /x show mp-1", "--db /x --watch=true show mp-1"}}, true},
		{bdPlacements{"show mp-1 --watch --long", []string{"--long=true show mp-1 --watch"}}, true},
		{bdPlacements{"show mp-1 --watch --long -C /d", []string{"--long=true -C /d show mp-1 --watch", "-C /d --long=true show mp-1 --watch"}}, true},
		{bdPlacements{"show --id=mp-1 --watch", []string{"--id=mp-1 show --watch", "--id mp-1 show --watch"}}, true},
		{bdPlacements{"show --current --watch", []string{"--current=true show --watch"}}, true},
		{bdPlacements{"show mp-1 --watch=false", []string{"--watch=false show mp-1"}}, false},
		{bdPlacements{"show mp-1 --watch --as-of main", []string{"--as-of=main show mp-1 --watch", "--as-of main show mp-1 --watch"}}, false},
	} {
		placements := tc.argvs()
		want, wantOK := parseBdShowWatchArgs(placements[0])
		if wantOK != tc.ok {
			t.Fatalf("parseBdShowWatchArgs(%q) ok = %v, want %v", placements[0], wantOK, tc.ok)
		}
		for _, args := range placements[1:] {
			if got, ok := parseBdShowWatchArgs(args); ok != wantOK || !reflect.DeepEqual(got, want) {
				t.Errorf("parseBdShowWatchArgs(%q) = %+v, %v; want %+v, %v as for %q", args, got, ok, want, wantOK, placements[0])
			}
		}
	}
}

// TestBdArgsReadOnlyReadsAFlagBeforeTheVerb pins which argvs the read
// disclosure treats as reads: a read verb wherever bd finds it.
func TestBdArgsReadOnlyReadsAFlagBeforeTheVerb(t *testing.T) {
	for _, tc := range []struct {
		bdPlacements
		read bool
	}{
		{bdPlacements{"list --json -C /d", []string{"-C/d list --json", "-C /d list --json", "--directory=/d list --json"}}, true},
		{bdPlacements{"list --type=task", []string{"--type=task list", "-t task list"}}, true},
		{bdPlacements{"ready -n 5", []string{"-n 5 ready"}}, true},
		{bdPlacements{"show mp-1 --long", []string{"--long=true show mp-1"}}, true},
		{bdPlacements{"search crash --limit 5", []string{"--limit=5 search crash"}}, true},
		{bdPlacements{"create hello --type=task", []string{"--type=task create hello", "-t task create hello"}}, false},
		{bdPlacements{"update mp-1 --status=open", []string{"--status=open update mp-1"}}, false},
	} {
		for _, args := range tc.argvs() {
			if got := bdArgsReadOnly(args); got != tc.read {
				t.Errorf("bdArgsReadOnly(%q) = %v, want %v", args, got, tc.read)
			}
		}
	}
}

// TestBdArgsFlagValueReadsAFlagBeforeTheVerb pins that the --db the
// disclosure names is read under the flags of the command bd runs, whichever
// side of the verb a flag is given on.
func TestBdArgsFlagValueReadsAFlagBeforeTheVerb(t *testing.T) {
	for _, tc := range []struct {
		bdPlacements
		want string
	}{
		{bdPlacements{"list -t task --db /a/.beads", []string{"-t task list --db /a/.beads", "--type=task list --db=/a/.beads", "--type task --db /a/.beads list"}}, "/a/.beads"},
		{bdPlacements{"list --title-contains --db /a/.beads", []string{"--title-contains --db list /a/.beads"}}, ""},
	} {
		for _, args := range tc.argvs() {
			if got := bdArgsFlagValue(args, "--db"); got != tc.want {
				t.Errorf("bdArgsFlagValue(%q, %q) = %q, want %q", args, "--db", got, tc.want)
			}
		}
	}
}

// TestStripGCOwnFlagsReadsAFlagBeforeTheVerb pins that gc takes its own flag
// off the verb it belongs to wherever the verb and the flag stand in the
// argv, and leaves it on any other verb for bd to refuse.
func TestStripGCOwnFlagsReadsAFlagBeforeTheVerb(t *testing.T) {
	for _, tc := range []struct {
		args  string
		want  string
		given bool
	}{
		{args: "import archive.jsonl --skip-infra", want: "import archive.jsonl", given: true},
		{args: "--skip-infra import archive.jsonl", want: "import archive.jsonl", given: true},
		{args: "--dry-run=true import archive.jsonl --skip-infra", want: "--dry-run=true import archive.jsonl", given: true},
		{args: "-i archive.jsonl import --skip-infra", want: "-i archive.jsonl import", given: true},
		{args: "--force=true delete mp-1 --gc-allow-dangling-edges", want: "--force=true delete mp-1", given: true},
		{args: "-f delete mp-1 --gc-allow-dangling-edges", want: "-f delete mp-1 --gc-allow-dangling-edges"},
		{args: "list --skip-infra", want: "list --skip-infra"},
		{args: "--json=true import archive.jsonl --gc-allow-dangling-edges", want: "--json=true import archive.jsonl --gc-allow-dangling-edges"},
	} {
		args := strings.Fields(tc.args)
		got, given := stripGCOwnFlags(args)
		if !slices.Equal(got, strings.Fields(tc.want)) || given != tc.given {
			t.Errorf("stripGCOwnFlags(%q) = %q, %v; want %q, %v", args, got, given, strings.Fields(tc.want), tc.given)
		}
	}
}
