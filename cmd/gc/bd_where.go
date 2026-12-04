package main

import (
	"fmt"
	"slices"
	"strings"

	"github.com/gastownhall/gascity/internal/bdflags"
	"github.com/gastownhall/gascity/internal/config"
)

// `gc bd where <id>` names the store gc routes a bead id to. bd's own where
// names the store it runs in and takes no id, so gc reads the id as the
// command's subject. resolveBdScopeTarget routes the command by the id's
// prefix (bdAddressedSubjects), the by-id door refuses it for a bead a class
// binding holds (bdByIDSubjectTable), and bd's where then runs in the routed
// store with the id removed. bd prints the answer, and gc prints none of its
// own.

// bdWhereSubjects returns the positionals of a `where` argv as bd parses it
// (bdByIDTableSubjects). ok is false for any other verb, and for an argv the
// pinned bd inventories do not all parse alike, such as one carrying a flag no
// pinned bd build declares. bd then runs that argv as given.
func bdWhereSubjects(args []string) ([]string, bool) {
	if verb, _ := bdflags.SplitGlobalFlags(args); verb != "where" {
		return nil, false
	}
	table, ok := bdByIDTableSubjects(args)
	if !ok || table.path != "where" {
		return nil, false
	}
	return table.subjects, true
}

// bdWhereNamesDirectory reports whether bd reads a -C directory in a `where`
// argv. bd then opens that directory's store in place of the one gc pins
// through BEADS_DIR (bd's applyChangeDirSelection). The argv is resolved as
// each pinned inventory resolves it, so every spelling pflag takes counts,
// -C<dir> and -C=<dir> among them, and a -C that is another flag's value, as
// in `--actor -C`, does not. An empty directory does not count, because bd
// ignores it.
func bdWhereNamesDirectory(args []string) bool {
	for _, inv := range bdflags.Inventories() {
		res, err := inv.Resolve(args)
		if err == nil && slices.ContainsFunc(res.Flags["--directory"], func(dir string) bool { return strings.TrimSpace(dir) != "" }) {
			return true
		}
	}
	return false
}

// bdWhereArgs returns the argv bd runs for `gc bd where <id>`: bd's own where
// without the id, so that bd names the store doBd resolved for the id. Any
// other argv, `where` with no id among them, comes back unchanged.
//
// An id is refused when gc routes it by its prefix and no single bound store
// owns that prefix (bdPrefixOwner). resolveBdScopeTarget would then pick the
// store by its bead-ID auto-detect or by the caller's directory or GC_RIG, and
// bd would print that store as if the id routed there. The prefix is not
// checked when the caller chose the store. scopePinned reports an explicit
// --rig or --city, which resolveBdScopeTarget routes by, and a -C directory
// names the store bd opens (bdWhereNamesDirectory).
func bdWhereArgs(cfg *config.City, cityPath string, scopePinned bool, args []string) ([]string, error) {
	ids, ok := bdWhereSubjects(args)
	if !ok || len(ids) == 0 {
		return args, nil
	}
	if len(ids) > 1 {
		return nil, fmt.Errorf("usage: gc bd where [--json] [<issue-id>]")
	}
	id := ids[0]
	if !scopePinned && !bdWhereNamesDirectory(args) {
		if _, owned := bdPrefixOwner(cfg, bdCityScopeTarget(cityPath, cfg), cityPath, id); !owned {
			return nil, fmt.Errorf("where %s: no single bound store in this city owns that id's prefix, so gc routes the id to no store. `gc rig list` shows the prefix of the city and of each rig", id)
		}
	}
	// The id is the token whose removal leaves bd's parse with no positional.
	// Removing an equal token that is a flag's value passes that test only
	// when the id itself comes next, and the argv left is then the same.
	for i, arg := range args {
		if arg != id {
			continue
		}
		rest := slices.Delete(slices.Clone(args), i, i+1)
		if left, ok := bdWhereSubjects(rest); ok && len(left) == 0 {
			return rest, nil
		}
	}
	return nil, fmt.Errorf("where %s: the id could not be told apart from the flags around it", id)
}
