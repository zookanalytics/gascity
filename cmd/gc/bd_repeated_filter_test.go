package main

import (
	"bytes"
	"os"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/bdflags"
)

func TestRewriteBdRepeatedFilterArgs(t *testing.T) {
	tests := []struct {
		name string
		args []string
		want []string
	}{
		{
			name: "repeated status gains one flag with every value",
			args: []string{"list", "--status=open", "--status=in_progress"},
			want: []string{"list", "--status=open", "--status=in_progress", "--status=open,in_progress"},
		},
		{
			name: "separate values and the shorthand count as the same filter",
			args: []string{"list", "--status", "open", "-s", "in_progress", "--json"},
			want: []string{"list", "--status", "open", "-s", "in_progress", "--json", "--status=open,in_progress"},
		},
		{
			name: "the --state alias counts as --status",
			args: []string{"list", "--status=open", "--state=in_progress"},
			want: []string{"list", "--status=open", "--state=in_progress", "--status=open,in_progress"},
		},
		{
			name: "comma lists are merged, each value once",
			args: []string{"list", "--status=open,blocked", "--status=blocked, closed"},
			want: []string{"list", "--status=open,blocked", "--status=blocked, closed", "--status=open,blocked,closed"},
		},
		{
			name: "repeated id on list",
			args: []string{"list", "--id", "demo-1", "--id", "demo-2"},
			want: []string{"list", "--id", "demo-1", "--id", "demo-2", "--id=demo-1,demo-2"},
		},
		{
			name: "two repeated filters each gain their flag",
			args: []string{"list", "--status=open", "--id=demo-1", "--status=closed", "--id=demo-2"},
			want: []string{"list", "--status=open", "--id=demo-1", "--status=closed", "--id=demo-2", "--status=open,closed", "--id=demo-1,demo-2"},
		},
		{
			name: "repeated status on search",
			args: []string{"search", "auth", "--status=open", "--status=closed"},
			want: []string{"search", "auth", "--status=open", "--status=closed", "--status=open,closed"},
		},
		{
			name: "repeated id on count",
			args: []string{"count", "--id=demo-1", "--id=demo-2"},
			want: []string{"count", "--id=demo-1", "--id=demo-2", "--id=demo-1,demo-2"},
		},
		{
			name: "repeated status on human list",
			args: []string{"human", "list", "-s", "open", "-s", "closed"},
			want: []string{"human", "list", "-s", "open", "-s", "closed", "--status=open,closed"},
		},
		{
			name: "a positional that names no subcommand stays search's query",
			args: []string{"search", "list", "--status=open", "--status=closed"},
			want: []string{"search", "list", "--status=open", "--status=closed", "--status=open,closed"},
		},
		{
			name: "a status of all among them folds to all",
			args: []string{"list", "--status=all", "--status=open"},
			want: []string{"list", "--status=all", "--status=open", "--status=all"},
		},
		{
			name: "an id of all is only an id",
			args: []string{"list", "--id=all", "--id=demo-1"},
			want: []string{"list", "--id=all", "--id=demo-1", "--id=all,demo-1"},
		},
		{
			name: "an empty value leaves the argv for bd to read",
			args: []string{"list", "--status=open", "--status="},
			want: []string{"list", "--status=open", "--status="},
		},
		{
			name: "global flags before the verb still resolve it",
			args: []string{"--json", "-C", "/some/dir", "list", "-s", "open", "-s", "closed"},
			want: []string{"--json", "-C", "/some/dir", "list", "-s", "open", "-s", "closed", "--status=open,closed"},
		},
		{
			name: "a filter before the verb repeats the one after it",
			args: []string{"--status=open", "search", "crash", "--status=closed"},
			want: []string{"--status=open", "search", "crash", "--status=closed", "--status=open,closed"},
		},
		{
			name: "a filter before the verb with its value apart",
			args: []string{"--status", "open", "search", "crash", "--status", "closed"},
			want: []string{"--status", "open", "search", "crash", "--status", "closed", "--status=open,closed"},
		},
		{
			name: "a filter between the command's words repeats the one after them",
			args: []string{"human", "--status=open", "list", "--status=closed"},
			want: []string{"human", "--status=open", "list", "--status=closed", "--status=open,closed"},
		},
		{
			name: "a filter before the verb and the flag goes before the --",
			args: []string{"-s", "open", "search", "--status=closed", "--", "-s"},
			want: []string{"-s", "open", "search", "--status=closed", "--status=open,closed", "--", "-s"},
		},
		{
			name: "a request for help is left alone",
			args: []string{"search", "crash", "--status=open", "--status=closed", "--help"},
			want: []string{"search", "crash", "--status=open", "--status=closed", "--help"},
		},
		{
			name: "a shorthand run ending in a flag that takes the next argument is left alone",
			args: []string{"search", "crash", "-rs", "open", "-s", "closed"},
			want: []string{"search", "crash", "-rs", "open", "-s", "closed"},
		},
		{
			name: "the flag goes before the -- that ends the flags",
			args: []string{"search", "--status=open", "--status=closed", "--", "--status=x"},
			want: []string{"search", "--status=open", "--status=closed", "--status=open,closed", "--", "--status=x"},
		},
		{
			name: "a -- that is a flag's value does not end the flags",
			args: []string{"list", "--title", "--", "-s", "open", "-s", "closed"},
			want: []string{"list", "--title", "--", "-s", "open", "-s", "closed", "--status=open,closed"},
		},
		{
			name: "one status is left alone",
			args: []string{"list", "--status=open"},
			want: []string{"list", "--status=open"},
		},
		{
			name: "the comma form is left alone",
			args: []string{"list", "--status=open,in_progress"},
			want: []string{"list", "--status=open,in_progress"},
		},
		{
			name: "an identical repeat drops nothing and is left alone",
			args: []string{"list", "--status=open", "-s", "open"},
			want: []string{"list", "--status=open", "-s", "open"},
		},
		{
			name: "a status that is another flag's value is not a repeat",
			args: []string{"list", "--title", "--status=open", "--status=closed"},
			want: []string{"list", "--title", "--status=open", "--status=closed"},
		},
		{
			name: "a repeated slice filter already adds up and is left alone",
			args: []string{"list", "--label=a", "--label=b"},
			want: []string{"list", "--label=a", "--label=b"},
		},
		{
			name: "count's --status takes one value, so it has no comma form to fold into",
			args: []string{"count", "--status=open", "--status=closed"},
			want: []string{"count", "--status=open", "--status=closed"},
		},
		{
			name: "update's --status sets the status and is left alone",
			args: []string{"update", "demo-1", "--status=open", "--status=closed"},
			want: []string{"update", "demo-1", "--status=open", "--status=closed"},
		},
		{
			name: "an argv bd cannot parse is forwarded for bd to report",
			args: []string{"list", "--status=open", "--status=closed", "--no-such-flag"},
			want: []string{"list", "--status=open", "--status=closed", "--no-such-flag"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := rewriteBdRepeatedFilterArgs(tt.args)
			if !equalArgs(got, tt.want) {
				t.Fatalf("rewriteBdRepeatedFilterArgs(%q) = %q, want %q", tt.args, got, tt.want)
			}
		})
	}
}

// TestRewriteBdRepeatedFilterArgsFoldsForTheBuildsThatAcceptTheArgv pins that
// a pinned build which rejects the argv has no say in the fold: count's
// --parent is unknown to some pinned builds, and the builds that know it still
// get the --id that carries both ids.
func TestRewriteBdRepeatedFilterArgsFoldsForTheBuildsThatAcceptTheArgv(t *testing.T) {
	args := []string{"count", "--parent=demo-1", "--id=demo-2", "--id=demo-3"}
	var accept, reject []string
	for _, inv := range bdflags.Inventories() {
		if _, err := inv.Resolve(args); err != nil {
			reject = append(reject, inv.Name)
		} else {
			accept = append(accept, inv.Name)
		}
	}
	if len(accept) == 0 || len(reject) == 0 {
		t.Fatalf("want a pinned build that accepts %q and one that rejects it; accept=%q reject=%q", args, accept, reject)
	}
	want := []string{"count", "--parent=demo-1", "--id=demo-2", "--id=demo-3", "--id=demo-2,demo-3"}
	if got := rewriteBdRepeatedFilterArgs(args); !equalArgs(got, want) {
		t.Fatalf("rewriteBdRepeatedFilterArgs(%q) = %q, want %q", args, got, want)
	}
}

// TestBdCommaListFiltersMatchTheInventories keeps bdCommaListFilters equal to
// what every pinned bd declares. Each spelling is a string flag of its
// command, the documented spelling's usage says it takes a
// comma-separated list, and a further spelling is bd's hidden alias for the
// documented one. Every other string flag that documents a comma-separated
// list belongs to a tracker sync, whose lists choose what the sync writes
// rather than which beads a read returns, so a pinned bd that adds a comma
// list to any other command fails here until the table names it.
func TestBdCommaListFiltersMatchTheInventories(t *testing.T) {
	documentsCommaList := func(usage string) bool {
		return strings.Contains(strings.ToLower(usage), "comma-separated")
	}
	for _, inv := range bdflags.Inventories() {
		for path, filters := range bdCommaListFilters {
			flags := map[string]bdflags.InventoryFlag{}
			for _, f := range inv.Flags(path) {
				flags["--"+f.Name] = f
			}
			for _, spellings := range filters {
				for i, name := range spellings {
					f, ok := flags[name]
					switch {
					case !ok:
						t.Errorf("%s: %s declares no %s", inv.Name, path, name)
					case f.Type != "string":
						t.Errorf("%s: %s %s is a %s flag, not a string flag", inv.Name, path, name, f.Type)
					case i == 0 && !documentsCommaList(f.Usage):
						t.Errorf("%s: %s %s does not document a comma-separated list: %q", inv.Name, path, name, f.Usage)
					case i > 0 && (!f.Hidden || f.Usage != "Alias for "+spellings[0]):
						t.Errorf("%s: %s %s is not bd's hidden alias for %s: hidden=%v usage=%q", inv.Name, path, name, spellings[0], f.Hidden, f.Usage)
					}
				}
			}
		}
		for _, path := range inv.Paths() {
			named := map[string]bool{}
			for _, spellings := range bdCommaListFilters[path] {
				for _, name := range spellings {
					named[name] = true
				}
			}
			for _, f := range inv.Flags(path) {
				if f.Type == "string" && documentsCommaList(f.Usage) && !named["--"+f.Name] && !strings.HasSuffix(path, " sync") {
					t.Errorf("%s: %s --%s documents a comma-separated list, and bdCommaListFilters does not name it", inv.Name, path, f.Name)
				}
			}
		}
	}
}

// TestGcBdListForwardsEveryValueOfARepeatedStatus pins the passthrough end
// to end: bd receives the given flags and, after them, one --status that
// carries both values, so it lists the rows of both statuses.
func TestGcBdListForwardsEveryValueOfARepeatedStatus(t *testing.T) {
	capture := bdSQLRefusalCity(t, "")
	t.Setenv("BD_STUB_STDOUT", "[]")

	args := []string{"list", "--status=open", "--status=in_progress", "--json"}
	var stdout, stderr bytes.Buffer
	if code := doBd(args, &stdout, &stderr); code != 0 {
		t.Fatalf("doBd(%v) = %d; stderr=%q", args, code, stderr.String())
	}
	data, err := os.ReadFile(capture)
	if err != nil {
		t.Fatalf("bd was not invoked for %v: %v", args, err)
	}
	if want := "list --status=open --status=in_progress --json --status=open,in_progress"; !strings.Contains(string(data), want) {
		t.Fatalf("bd received %q, want %q", data, want)
	}
}

// TestGcBdForwardsAFilterGivenBeforeTheVerb pins the passthrough end to end
// for a filter given before the command's words: doBd hands the fold the argv
// as given, so bd receives one --status that carries both values.
func TestGcBdForwardsAFilterGivenBeforeTheVerb(t *testing.T) {
	capture := bdSQLRefusalCity(t, "")
	t.Setenv("BD_STUB_STDOUT", "[]")

	args := []string{"--status=open", "search", "crash", "--status=closed", "--json"}
	var stdout, stderr bytes.Buffer
	if code := doBd(args, &stdout, &stderr); code != 0 {
		t.Fatalf("doBd(%v) = %d; stderr=%q", args, code, stderr.String())
	}
	data, err := os.ReadFile(capture)
	if err != nil {
		t.Fatalf("bd was not invoked for %v: %v", args, err)
	}
	if want := "--status=open search crash --status=closed --json --status=open,closed"; !strings.Contains(string(data), want) {
		t.Fatalf("bd received %q, want %q", data, want)
	}
}
