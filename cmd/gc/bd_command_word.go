package main

import (
	"slices"
	"strconv"
	"strings"

	"github.com/gastownhall/gascity/internal/bdflags"
)

// bdCommandWordAt returns the index of the token bd takes as the first word of
// the command it runs. It returns false when the argv names no command, or
// when placing the word takes bd's own lookup and no pinned build accepts the
// argv or two place the word differently.
//
// bd's cobra finds the command by stepping over the flags in front of its
// words, and pflag then parses every flag in the argv as that command's, the
// ones in front included. So `bd --type=molecule list` and `bd -t molecule
// list` both run `list --type molecule`.
//
// The word is placed without the lookup where the answer is plain: at argv[0]
// when that token is a word, and past a run of bd's root flags spelled as the
// root manifests name them, which cobra's lookup steps over the same way.
// Neither reads the flags after the word, which bd may still reject. Any other
// token in front of the word, such as a command's own flag, a run of
// shorthands or an attached value, sends the argv to bdCommandWordByLookup,
// which resolves it under every pinned build.
func bdCommandWordAt(bdArgs []string) (int, bool) {
	values, bools := bdflags.GlobalValueFlags(), bdflags.GlobalBoolFlags()
	for i := 0; i < len(bdArgs); i++ {
		arg := bdArgs[i]
		if !strings.HasPrefix(arg, "-") {
			return i, true
		}
		name, value, inline := strings.Cut(arg, "=")
		switch {
		case name == "-h" || name == "--help":
			// cobra's lookup runs before its help flag exists, so the
			// root manifests do not say how the lookup steps over it.
			return bdCommandWordByLookup(bdArgs)
		case bools[name] && !inline:
		case bools[name] && bdParsesAsBool(value):
		case values[name] && inline:
		case values[name] && i+1 < len(bdArgs):
			i++
		default:
			return bdCommandWordByLookup(bdArgs)
		}
	}
	return 0, false
}

// bdParsesAsBool reports whether pflag accepts value for a bool flag.
func bdParsesAsBool(value string) bool {
	_, err := strconv.ParseBool(value)
	return err == nil
}

// bdCommandWordByLookup places the command's first word with bd's own lookup.
// Each pinned build resolves the argv (bdflags Inventory.Resolve), and the
// first token pflag reads as a positional under the resolved command's flags
// must spell that command's first word, by its name or an alias: otherwise
// cobra's lookup and pflag disagree about which token names the command. A
// build that rejects the argv is skipped, because bd of that build exits on it
// whatever gc reads into it.
func bdCommandWordByLookup(bdArgs []string) (int, bool) {
	at := -1
	for _, inv := range bdflags.Inventories() {
		res, err := inv.Resolve(bdArgs)
		if err != nil {
			continue
		}
		i, ok := bdFirstPositional(inv.FlagSpecs(res.Path), bdArgs)
		if !ok || !bdNamesCommand(inv, res.Path, bdArgs[i]) || (at >= 0 && i != at) {
			return 0, false
		}
		at = i
	}
	return at, at >= 0
}

// bdFirstPositional returns the index of the first token pflag reads as a
// positional argument under specs, stepping over each flag and the value it
// takes. It returns false when the flags end ("--") or the argv runs out first,
// or a flag does not parse.
func bdFirstPositional(specs []bdflags.FlagSpec, args []string) (int, bool) {
	for i := 0; i < len(args); {
		tok := args[i]
		switch {
		case tok == "--":
			return 0, false
		case len(tok) < 2 || tok[0] != '-':
			return i, true
		}
		w, err := bdflags.FlagTokenWidth(specs, args[i:])
		if err != nil {
			return 0, false
		}
		i += w
	}
	return 0, false
}

// bdNamesCommand reports whether tok is the name or an alias of the first
// command on path, the command path an inventory resolved.
func bdNamesCommand(inv *bdflags.Inventory, path, tok string) bool {
	first, _, _ := strings.Cut(path, " ")
	if first == "" {
		return false
	}
	if tok == first {
		return true
	}
	c := inv.Command(first)
	return c != nil && slices.Contains(c.Aliases, tok)
}
