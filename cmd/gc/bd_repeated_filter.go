package main

import (
	"slices"
	"strings"

	"github.com/gastownhall/gascity/internal/bdflags"
)

// bdCommaListFilters are the filters of bd's bead reads that take several
// values as one comma-separated value, by command path. Each filter lists its
// long spellings, the documented one first: list's hidden --state is bd's
// alias for --status, which bd reads only when --status is empty.
// TestBdCommaListFiltersMatchTheInventories keeps the set equal to what the
// pinned inventories declare.
var bdCommaListFilters = map[string][][]string{
	"count":      {{"--id"}},
	"human list": {{"--status"}},
	"list":       {{"--status", "--state"}, {"--id"}},
	"search":     {{"--status"}},
}

// rewriteBdRepeatedFilterArgs adds one flag that carries every value of a
// comma-list filter (bdCommaListFilters) the argv gives more than once with
// different values, and returns every other argv unchanged.
//
// Every pinned build documents the comma-separated form as all of a
// filter's values. search --status, human list --status and count --id keep
// the last value of a repeated flag, so `search crash --status=open
// --status=in_progress` matches the in_progress rows alone and exits 0, and
// nothing in its output says the open rows are missing. bd 1.4.0's list
// reads a repeated --status, --state or --id as the union of that flag's
// values, but reads --state only when --status is empty, so `list
// --status=open --state=in_progress` lists the open rows alone. So the
// rewrite adds `--status=open,in_progress` where the flags end, and leaves
// the given flags as written. A flag that keeps its last value then ends on
// every value, and a list flag's union then holds every value its filter
// was given, --state's included.
//
// The argv is read as each pinned build reads it. cobra hands the command it
// runs every flag in the argv, so a filter given before the command's words
// or between them counts as well as one given after them: `--status=open
// search crash --status=closed` repeats search's --status. A build that
// rejects the argv exits on it whatever is added, so the flag is added only
// when every build that accepts the argv adds the same one at the same place.
// Fails open like rewriteBdWispTierArgs: an argv no build accepts, or one the
// builds read differently, is forwarded untouched, for bd to report or to
// read as given.
func rewriteBdRepeatedFilterArgs(bdArgs []string) []string {
	if !bdMayRepeatACommaListFilter(bdArgs) {
		return bdArgs
	}
	var out []string
	for _, inv := range bdflags.Inventories() {
		res, err := inv.Resolve(bdArgs)
		if err != nil {
			continue
		}
		folded, ok := bdRepeatedFilterFold(inv, res, bdArgs)
		if !ok || (out != nil && !slices.Equal(folded, out)) {
			return bdArgs
		}
		out = folded
	}
	if out == nil {
		return bdArgs
	}
	return out
}

// bdMayRepeatACommaListFilter reports whether two of bdArgs' tokens can give
// a comma-list filter a value, so an argv that cannot repeat one skips the
// inventory resolve. Such a token is a long spelling bdCommaListFilters
// names, with its value or without, or a run of shorthands, which can hold a
// filter's shorthand.
func bdMayRepeatACommaListFilter(bdArgs []string) bool {
	n := 0
	for _, tok := range bdArgs {
		name, _, _ := strings.Cut(tok, "=")
		if bdNamesACommaListFilter(name) || (len(tok) > 1 && tok[0] == '-' && tok[1] != '-') {
			n++
		}
	}
	return n >= 2
}

// bdNamesACommaListFilter reports whether name is a long spelling of a
// filter in bdCommaListFilters, under any command.
func bdNamesACommaListFilter(name string) bool {
	for _, filters := range bdCommaListFilters {
		for _, spellings := range filters {
			if slices.Contains(spellings, name) {
				return true
			}
		}
	}
	return false
}

// bdRepeatedFilterFold returns bdArgs with the flags rewriteBdRepeatedFilterArgs
// adds for the build inv describes, which resolved bdArgs as res. It parses
// the whole argv under that command's flags, the command's words included as
// positionals, so a flag on either side of a word counts. It returns false
// when the build reads the argv in a way that parse cannot follow: it prints
// help, it does not parse the command's flags, or its command lookup and its
// flag parser disagree about which arguments name the command (see
// resolveBdSplitCommand).
func bdRepeatedFilterFold(inv *bdflags.Inventory, res bdflags.Resolved, bdArgs []string) ([]string, bool) {
	if res.Help || res.DisableFlagParsing {
		return nil, false
	}
	filters := bdCommaListFilters[res.Path]
	if len(filters) == 0 {
		return bdArgs, true
	}
	specs := inv.FlagSpecs(res.Path)
	for _, tok := range bdArgs {
		if tok == "--" {
			break
		}
		if bdflags.ClusterTakesNextToken(specs, tok) {
			return nil, false
		}
	}
	parsed, err := bdflags.ParseArgs(specs, bdArgs)
	words := len(strings.Fields(res.Path))
	if err != nil || len(parsed.Positionals) != words+len(res.Positionals) || !slices.Equal(parsed.Positionals[words:], res.Positionals) {
		return nil, false
	}
	var folded []string
	for _, spellings := range filters {
		if flag, fold := bdFoldedFilter(parsed, spellings); fold {
			folded = append(folded, flag)
		}
	}
	if len(folded) == 0 {
		return bdArgs, true
	}
	at := bdFlagsEnd(specs, bdArgs)
	if at < 0 {
		return nil, false
	}
	out := make([]string, 0, len(bdArgs)+len(folded))
	out = append(out, bdArgs[:at]...)
	out = append(out, folded...)
	return append(out, bdArgs[at:]...), true
}

// bdFoldedFilter returns the one flag that carries every value the parsed
// argv gives the filter spelled by spellings, each once and in the order
// given, and whether the argv gives that filter values that differ.
//
// A status of "all" folds to --status=all, because bd reads "all" as every
// status and refuses it beside another status. A flag that keeps its last
// value then reads every status. bd 1.4.0's list unions its --status
// values, so it refuses such an argv with or without the added flag.
//
// A given value that names nothing, such as --status=, folds nothing and
// leaves the argv for bd to read: bd takes an empty filter as no filter, and
// a comma list cannot say that beside other values.
func bdFoldedFilter(parsed bdflags.ParsedArgs, spellings []string) (string, bool) {
	var given []string
	for _, f := range parsed.Flags {
		if slices.Contains(spellings, f.Long) {
			given = append(given, f.Value)
		}
	}
	if len(given) < 2 || !slices.ContainsFunc(given[1:], func(v string) bool { return v != given[0] }) {
		return "", false
	}
	var values []string
	for _, value := range given {
		named := false
		for _, v := range strings.Split(value, ",") {
			if v = strings.TrimSpace(v); v == "" {
				continue
			}
			named = true
			if !slices.Contains(values, v) {
				values = append(values, v)
			}
		}
		if !named {
			return "", false
		}
	}
	if spellings[0] == "--status" && slices.Contains(values, "all") {
		values = []string{"all"}
	}
	return spellings[0] + "=" + strings.Join(values, ","), true
}

// bdFlagsEnd returns the index of the "--" that ends args' flags, or
// len(args) when none does. It steps over each flag's value as pflag reads
// it, so a "--" that is a flag's value does not end the flags, and returns -1
// for an argv it cannot step through.
func bdFlagsEnd(specs []bdflags.FlagSpec, args []string) int {
	for i := 0; i < len(args); {
		tok := args[i]
		switch {
		case tok == "--":
			return i
		case len(tok) < 2 || tok[0] != '-':
			i++
		default:
			w, err := bdflags.FlagTokenWidth(specs, args[i:])
			if err != nil {
				return -1
			}
			i += w
		}
	}
	return len(args)
}
