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
// Fails open like rewriteBdWispTierArgs: an argv that pflag cannot parse
// under the pinned builds' flags is forwarded untouched, for bd to report.
func rewriteBdRepeatedFilterArgs(bdArgs []string) []string {
	path, pathArgs, ok := bdCommandPath(bdArgs)
	filters := bdCommaListFilters[path]
	if !ok || len(filters) == 0 {
		return bdArgs
	}
	specs := append(bdflags.CommandFlagSpecs(path), bdflags.GlobalFlagSpecs()...)
	parsed, err := bdflags.ParseArgs(specs, pathArgs)
	if err != nil {
		return bdArgs
	}
	var folded []string
	for _, spellings := range filters {
		if flag, fold := bdFoldedFilter(parsed, spellings); fold {
			folded = append(folded, flag)
		}
	}
	if len(folded) == 0 {
		return bdArgs
	}
	end := bdFlagsEnd(specs, pathArgs)
	if end < 0 {
		return bdArgs
	}
	at := len(bdArgs) - len(pathArgs) + end
	out := make([]string, 0, len(bdArgs)+len(folded))
	out = append(out, bdArgs[:at]...)
	out = append(out, folded...)
	return append(out, bdArgs[at:]...)
}

// bdCommandPath returns the bd command path bdArgs runs ("list", "human
// list") and the arguments after its last word. Before each word it steps
// over global flags as bdRelocatedClassVerb does, and it takes a further word
// only when that word names a subcommand of the path so far, so a positional
// argument such as search's query stays an argument.
func bdCommandPath(bdArgs []string) (string, []string, bool) {
	path, rest, ok := bdRelocatedClassVerb(bdArgs)
	for ok {
		sub, subRest, more := bdRelocatedClassVerb(rest)
		if !more || !slices.Contains(bdflags.SubcommandsOf(path), sub) {
			break
		}
		path, rest = path+" "+sub, subRest
	}
	return path, rest, ok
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
