package workdir

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"text/template"
	"text/template/parse"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/pathutil"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

// ValidatePrunedWorkDirIsolation refuses a config in which sessions that
// prune their working directory when they close resolve it to a folder
// another agent's sessions work in, or to a folder that holds one. It also
// refuses an agent whose pruning sessions resolve to the folder of a named
// session the same agent backs. Pruning removes the folder with the files git
// ignores in it, such as build output and caches, whenever no open session
// works there, and nothing reports the loss.
//
// A session prunes its folder when its agent's prune_worker_dir is true, or
// when the setting is unset and the session is a pool session that is not a
// configured named session (sessionIdentities). That is the decision the
// controller makes for each session as it closes (cmd/gc
// closedSessionPrunesWorkerDir). With [daemon] auto_prune_worker_dir = false
// no session prunes its folder, so the check passes. Only a folder beneath
// WorktreesRoot counts as pruned, because the controller removes nothing
// outside it.
//
// Each agent's folders resolve through ResolveWorkDirPathStrict, the path
// session startup uses, under the city name CityName gives, for every
// identity the config gives a session of the agent: its own and the members
// of its pool when it runs numbered instances (sessionIdentities). A named
// session's folder resolves with the agent the runtime starts it with, the
// one config.FindAgent returns for its template (session.FindNamedSessionSpec):
// the configured agent, or a rig's copy of a generic scope = "rig" agent. It
// resolves under each name a start gives the session: its own identity, as
// the reconciler resolves it (cmd/gc createEffects.resolveNamed and
// buildDesiredStateWithSessionBeadsAtOpts), and the name SessionQualifiedName
// gives that identity, as a command or the API resolves it when it creates
// the session on demand (cmd/gc materializeSessionForTemplateWithOptions,
// internal/api Server.materializeNamedSessionWithContext). For a template
// that runs one session, that name is the template's own. A namepool's
// members, and a numbered pool's up to its max_active_sessions, are each
// resolved (poolMembers). A numbered pool with no max_active_sessions has its
// first member resolved, and each later member whose name appears in a
// folder the check resolves (laterNumberedMembers). That finds every later
// member whose folder meets another folder, and comes to an end, only while
// the pool's work_dir writes the member's name verbatim (rendersNameVerbatim)
// and never right before a digit (writesDigitAfterName). So while any session
// prunes a folder, the check refuses a numbered pool with no
// max_active_sessions whose work_dir reads the name any other way or writes a
// digit right after it. A folder that depends on a name given at run time,
// such as a session made by hand under another alias, is not checked. A link
// made by hand inside WorktreesRoot can hide a later member of such a pool:
// when the member's folder links to another agent's folder, whose path does
// not name the member, the check never resolves that member. An identity
// whose work_dir does not expand is skipped, because session startup fails on
// the same error and no session works there. Folders compare after symlink
// resolution (pathutil.NormalizePathForCompare), in the form volumeFold gives
// them, so that two spellings the volume that holds WorktreesRoot takes for
// one name compare as one, such as names that differ only in letter case on
// the default volumes of macOS and Windows, or only in whether a letter such
// as é is written composed, on macOS. Whether a folder lies beneath
// WorktreesRoot is decided on the paths as written, as the controller decides
// it before it removes a folder.
//
// Every finding is reported. Each names the agent that prunes the folder, the
// folder, and the agent or named session that works in it. A rig's copy of a
// generic agent goes by the generic agent's name (agentEntryName).
func ValidatePrunedWorkDirIsolation(cityPath string, cfg *config.City) error {
	if cfg == nil || !cfg.Daemon.AutoPruneWorkerDirEnabled() {
		return nil
	}
	cityName := CityName(cityPath, cfg)
	root := pathutil.NormalizePathForCompare(WorktreesRoot(cityPath))
	fold := volumeFold(root, runtime.GOOS)

	type folder struct {
		agent string
		id    sessionIdentity
		path  string
		key   string
	}
	var pruned, used []folder
	add := func(agent string, a config.Agent, ids []sessionIdentity) {
		for _, id := range ids {
			as := id.name
			if id.resolveAs != "" {
				as = id.resolveAs
			}
			path, err := ResolveWorkDirPathStrict(cityPath, cityName, as, a, cfg.Rigs)
			if err != nil {
				continue
			}
			canonical := pathutil.NormalizePathForCompare(path)
			f := folder{agent: agent, id: id, path: path, key: fold(canonical)}
			used = append(used, f)
			if id.prunes && canonical != root && lexicallyWithin(root, canonical) {
				pruned = append(pruned, f)
			}
		}
	}
	for i := range cfg.Agents {
		add(cfg.Agents[i].QualifiedName(), cfg.Agents[i], sessionIdentities(cfg.Agents[i], cfg.NamedSessions))
	}
	for i := range cfg.NamedSessions {
		named := &cfg.NamedSessions[i]
		a := config.FindAgent(cfg, named.TemplateQualifiedName())
		if a == nil {
			continue
		}
		id := sessionIdentity{name: named.QualifiedName(), named: true, prunes: prunesFolder(*a, false)}
		ids := []sessionIdentity{id}
		if start := SessionQualifiedName(cityPath, *a, cfg.Rigs, id.name, ""); start != id.name {
			id.resolveAs = start
			ids = append(ids, id)
		}
		add(agentEntryName(cfg, a), *a, ids)
	}

	// A later member of a pool with no max_active_sessions is resolved once a
	// folder the check resolves names it, and its own folder can name a
	// member of another such pool, so the scan repeats until it names no
	// member the check has not resolved. It ends because no pool it scans
	// writes a digit right after the name: a member's folder then names only
	// its own number and numbers the rest of its path writes, so the scan
	// names no number that no folder held before.
	var errs []error
	var verbatim []config.Agent
	var unlisted []unlistedPool
	for i := range cfg.Agents {
		a := cfg.Agents[i]
		if !unlimitedNumberedPool(a) {
			continue
		}
		switch {
		case !rendersNameVerbatim(a.WorkDir):
			unlisted = append(unlisted, unlistedPool{
				agent: a,
				why: "can read the session's name other than as {{.Agent}} or {{.AgentBase}}, " +
					"such as in a condition, through dot or a variable, or inside range, with or template",
				remedy: "use the name in work_dir only as {{.Agent}} or {{.AgentBase}}",
			})
		case writesDigitAfterName(cityPath, cityName, a, cfg.Rigs):
			unlisted = append(unlisted, unlistedPool{
				agent: a,
				why: "writes a digit right after the session's name, " +
					"and each session's folder then names a session with a longer number",
				remedy: "follow {{.Agent}} and {{.AgentBase}} in work_dir with a character that is not a digit",
			})
		default:
			verbatim = append(verbatim, a)
		}
	}
	resolved := make([]map[int]bool, len(verbatim))
	for i := range resolved {
		resolved[i] = map[int]bool{1: true}
	}
	for scanned := 0; scanned < len(used); {
		var seen []string
		for _, f := range used[scanned:] {
			seen = append(seen, fold(f.path), f.key)
		}
		scanned = len(used)
		for i, a := range verbatim {
			add(a.QualifiedName(), a, laterNumberedMembers(a, seen, resolved[i], fold))
		}
	}
	for _, u := range unlisted {
		if len(pruned) == 0 && !prunesFolder(u.agent, u.agent.SupportsGenericEphemeralSessions()) {
			continue
		}
		errs = append(errs, fmt.Errorf(
			"agent %q can run any number of pool sessions, and its work_dir %q %s, "+
				"so gc cannot list the folders its sessions work in; set max_active_sessions on agent %q, or %s",
			u.agent.QualifiedName(), u.agent.WorkDir, u.why, u.agent.QualifiedName(), u.remedy,
		))
	}

	// beneath lists, for each folder, the used folders at it or under it, so
	// each pruned folder finds every folder its removal takes.
	beneath := make(map[string][]int)
	for i := range used {
		for key := used[i].key; ; {
			beneath[key] = append(beneath[key], i)
			parent := filepath.Dir(key)
			if parent == key {
				break
			}
			key = parent
		}
	}
	reported := make(map[[4]string]bool)
	for _, p := range pruned {
		for _, i := range beneath[p.key] {
			u := used[i]
			who := fmt.Sprintf("agent %q", u.agent)
			if u.agent == p.agent {
				// An agent's sessions that all prune share a folder by the
				// agent's own choice. Only a named session that keeps its
				// folder loses files to the pruning of the agent's other
				// sessions.
				if !u.id.named || u.id.prunes {
					continue
				}
				who = fmt.Sprintf("its named session %q", u.id.name)
			}
			finding := [4]string{p.agent, p.key, who, u.key}
			if reported[finding] {
				continue
			}
			reported[finding] = true
			where := fmt.Sprintf("works in %q beneath it", u.path)
			if u.key == p.key {
				where = "works in the same folder"
			}
			errs = append(errs, fmt.Errorf(
				"agent %q prunes its session folder %q when a session closes, and %s %s; "+
					"set prune_worker_dir = false on agent %q, or give each a work_dir of its own",
				p.agent, p.path, who, where, p.agent,
			))
		}
	}
	return errors.Join(errs...)
}

// agentEntryName names the agent a stands for in a finding: a's own name when
// a is one of cfg.Agents, else the name of the generic scope = "rig" agent
// that config.FindAgent copies into a named session's rig. That agent holds
// the copy's prune_worker_dir and work_dir, so a finding names it as the
// agent to change, and its own sessions and its copies' sessions are one
// agent's sessions to the check.
func agentEntryName(cfg *config.City, a *config.Agent) string {
	for i := range cfg.Agents {
		if &cfg.Agents[i] == a {
			return a.QualifiedName()
		}
	}
	generic := *a
	generic.Dir = ""
	return generic.QualifiedName()
}

// sessionIdentity is a name a session of an agent runs under, whether a
// configured named session runs under it, and whether that session prunes
// its folder when it closes. The folder resolves under resolveAs when it is
// set: the name a start gives a named session in place of its own.
type sessionIdentity struct {
	name      string
	resolveAs string
	named     bool
	prunes    bool
}

// sessionIdentities lists the identities a's config gives its sessions other
// than its named sessions: its own, unless a named session runs under it, and
// the pool members poolMembers names when it runs numbered instances
// (SupportsExpandedSessionIdentities). Session startup resolves a pool slot's
// work_dir under its member's name.
//
// With prune_worker_dir set, every one of those sessions prunes its folder or
// none does. Unset, a pool session prunes its folder and any other keeps it.
// An agent that runs numbered instances runs its pool sessions under member
// names. A single-identity agent runs its pool seat under its own identity,
// unless a named session of the same template backs the agent: the
// reconciler collapses that seat onto the named session, which keeps its
// folder.
func sessionIdentities(a config.Agent, named []config.NamedSession) []sessionIdentity {
	own := a.QualifiedName()
	expands := a.SupportsExpandedSessionIdentities()
	pool := a.SupportsGenericEphemeralSessions()

	backed, ownNamed := false, false
	for i := range named {
		if named[i].TemplateQualifiedName() == own {
			backed = true
			ownNamed = ownNamed || named[i].QualifiedName() == own
		}
	}
	var ids []sessionIdentity
	if !ownNamed {
		ids = append(ids, sessionIdentity{name: own, prunes: prunesFolder(a, pool && !expands && !backed)})
	}
	if expands {
		for _, member := range poolMembers(a) {
			ids = append(ids, poolMemberIdentity(a, member))
		}
	}
	return ids
}

// poolMembers names the members of a's pool that sessionIdentities lists,
// under the names the controller gives a fresh pool slot (cmd/gc
// freshPoolSlotUpperBound and poolInstanceName). They are a namepool's loaded
// names, as many of them as poolSlotBound allows, and a numbered pool's
// members from "<name>-1" to "<name>-<bound>". A numbered pool with no bound
// has its first member, "<name>-1", and laterNumberedMembers names the rest
// that the check needs.
func poolMembers(a config.Agent) []string {
	upper, bounded := poolSlotBound(a)
	if names := a.NamepoolNames; len(names) > 0 {
		if bounded && upper < len(names) {
			names = names[:upper]
		}
		return names
	}
	if !bounded {
		upper = 1
	}
	members := make([]string, 0, upper)
	for n := 1; n <= upper; n++ {
		members = append(members, a.Name+"-"+strconv.Itoa(n))
	}
	return members
}

// unlimitedNumberedPool reports whether a runs numbered pool members with no
// bound on their number, so the check cannot resolve each of them.
func unlimitedNumberedPool(a config.Agent) bool {
	_, bounded := poolSlotBound(a)
	return a.SupportsExpandedSessionIdentities() && len(a.NamepoolNames) == 0 && !bounded
}

// unlistedPool is an unlimited numbered pool whose folders the check cannot
// list: why says what in its work_dir stops the listing, and remedy says how
// to lift it other than by setting max_active_sessions.
type unlistedPool struct {
	agent  config.Agent
	why    string
	remedy string
}

// laterNumberedMembers names each member of a's unlimited numbered pool whose
// name, "<name>-<n>" with n the whole digit run after "<name>-", occurs in
// seen and whose number resolved does not hold yet, and records that number
// in resolved. While the work_dir writes the member's name verbatim
// (rendersNameVerbatim) and never right before a digit
// (writesDigitAfterName), members' folders differ only where it writes the
// name, and each name ends where its digit run ends. So the path of a folder
// that holds a member's folder, or lies beneath it, names that member, unless
// the folder does the same with the first member's folder, which the check
// resolves already. seen holds paths in the form fold gives them, so the name
// is looked for in that form: where the volume ignores letter case, a path
// names a member in either case.
func laterNumberedMembers(a config.Agent, seen []string, resolved map[int]bool, fold func(string) string) []sessionIdentity {
	prefix := fold(a.Name + "-")
	var slots []int
	for _, s := range seen {
		for rest := s; ; {
			i := strings.Index(rest, prefix)
			if i < 0 {
				break
			}
			rest = rest[i+len(prefix):]
			end := 0
			for end < len(rest) && isDigit(rest[end]) {
				end++
			}
			n, err := strconv.Atoi(rest[:end])
			if err != nil || n < 2 || resolved[n] {
				continue
			}
			resolved[n] = true
			slots = append(slots, n)
		}
	}
	sort.Ints(slots)
	ids := make([]sessionIdentity, 0, len(slots))
	for _, n := range slots {
		ids = append(ids, poolMemberIdentity(a, a.Name+"-"+strconv.Itoa(n)))
	}
	return ids
}

// rendersNameVerbatim reports whether the work_dir template spec writes a
// session's name into the folder only through plain {{.Agent}} and
// {{.AgentBase}} actions, the only fields that differ between members of one
// pool. A template that reads the name any other way, such as in a condition,
// through a function, a variable or dot, or in a nested template, can give
// any member any folder. An unset work_dir, whose folders write the name
// verbatim or not at all, and a spec that does not parse, which names no
// folder, pass.
func rendersNameVerbatim(spec string) bool {
	if !strings.Contains(spec, "{{") {
		return true
	}
	tmpl, err := template.New("workdir").Parse(spec)
	if err != nil || tmpl.Tree == nil {
		return true
	}
	return verbatimNodes(tmpl.Root)
}

// writesDigitAfterName reports whether a's work_dir, which writes a member's
// name verbatim (rendersNameVerbatim), writes a digit right after it. Then
// the folder of member n names a member whose number is n with digits after
// it, such as member 10 in member 1's folder, whose own folder names a longer
// number again, so the later members laterNumberedMembers finds have no end.
// The work_dir resolves for members 1 and 2, whose folders differ only in the
// one digit of each written name, so each character after a place where they
// differ follows a name. A work_dir that does not expand names no folder, so
// it reports false.
func writesDigitAfterName(cityPath, cityName string, a config.Agent, rigs []config.Rig) bool {
	one, err := ResolveWorkDirPathStrict(cityPath, cityName, a.QualifiedInstanceName(a.Name+"-1"), a, rigs)
	if err != nil {
		return false
	}
	two, err := ResolveWorkDirPathStrict(cityPath, cityName, a.QualifiedInstanceName(a.Name+"-2"), a, rigs)
	if err != nil {
		return false
	}
	for i := 0; i+1 < len(one) && i < len(two); i++ {
		if one[i] != two[i] && isDigit(one[i+1]) {
			return true
		}
	}
	return false
}

// isDigit reports whether c is an ASCII digit.
func isDigit(c byte) bool {
	return c >= '0' && c <= '9'
}

// verbatimNodes reports whether list writes a session's name only through
// plain name actions, and branches only on conditions that do not read it.
func verbatimNodes(list *parse.ListNode) bool {
	if list == nil {
		return true
	}
	for _, node := range list.Nodes {
		switch n := node.(type) {
		case *parse.TextNode, *parse.CommentNode:
		case *parse.ActionNode:
			if !isNameAction(n.Pipe) && readsName(n.Pipe) {
				return false
			}
		case *parse.IfNode:
			if readsName(n.Pipe) || !verbatimNodes(n.List) || !verbatimNodes(n.ElseList) {
				return false
			}
		default:
			// range, with and template change or hide what dot holds.
			return false
		}
	}
	return true
}

// isNameAction reports whether pipe is a plain {{.Agent}} or {{.AgentBase}}.
func isNameAction(pipe *parse.PipeNode) bool {
	if pipe == nil || len(pipe.Decl) > 0 || len(pipe.Cmds) != 1 || len(pipe.Cmds[0].Args) != 1 {
		return false
	}
	field, ok := pipe.Cmds[0].Args[0].(*parse.FieldNode)
	return ok && len(field.Ident) == 1 && isNameField(field.Ident[0])
}

// readsName reports whether node can read a session's name: a field chain
// that starts at a name field, dot, a variable, or a pipeline that declares
// one.
func readsName(node parse.Node) bool {
	switch n := node.(type) {
	case *parse.PipeNode:
		if n == nil {
			return false
		}
		if len(n.Decl) > 0 {
			return true
		}
		for _, cmd := range n.Cmds {
			if readsName(cmd) {
				return true
			}
		}
	case *parse.CommandNode:
		for _, arg := range n.Args {
			if readsName(arg) {
				return true
			}
		}
	case *parse.FieldNode:
		return len(n.Ident) > 0 && isNameField(n.Ident[0])
	case *parse.ChainNode:
		return readsName(n.Node)
	case *parse.DotNode, *parse.VariableNode:
		return true
	}
	return false
}

// isNameField reports whether the PathContext field name holds the session's
// name.
func isNameField(name string) bool {
	return name == "Agent" || name == "AgentBase"
}

// poolMemberIdentity is the identity of the member of a's pool named member.
func poolMemberIdentity(a config.Agent, member string) sessionIdentity {
	return sessionIdentity{name: a.QualifiedInstanceName(member), prunes: prunesFolder(a, a.SupportsGenericEphemeralSessions())}
}

// poolSlotBound returns a's own max_active_sessions when it sets a positive
// one, the only bound cmd/gc freshPoolSlotUpperBound puts on a fresh pool
// slot's number.
func poolSlotBound(a config.Agent) (int, bool) {
	if m := a.EffectiveMaxActiveSessions(); m != nil && *m > 0 {
		return *m, true
	}
	return 0, false
}

// prunesFolder reports whether a session of a prunes its folder when it
// closes: as prune_worker_dir says when a sets it, and otherwise when the
// session is a pool session.
func prunesFolder(a config.Agent, poolSession bool) bool {
	if a.PruneWorkerDir != nil {
		return *a.PruneWorkerDir
	}
	return poolSession
}

// lexicallyWithin reports whether candidate is root or lies beneath it,
// comparing the paths as given.
func lexicallyWithin(root, candidate string) bool {
	if root == "" || candidate == "" {
		return false
	}
	if root == candidate {
		return true
	}
	rel, err := filepath.Rel(root, candidate)
	return err == nil && !pathutil.IsOutsideDir(rel)
}

// volumeFold returns the function that writes a path in the form the check
// compares it in, so that two spellings the volume that holds root takes for
// one name compare as one. goos names the operating system the check runs on.
// Where the volume ignores letter case (ignoresCase), a path is case-folded
// by Unicode's rules and then put in lower case. That is how APFS compares
// names where it ignores case: ß and ss are one name there, as are σ and ς,
// while İ and i are two. A volume elsewhere that ignores letter case can
// compare it by narrower rules, and the check then refuses two names that
// volume keeps apart, which costs a refused config and loses no folder. On
// macOS a path is also put in Unicode normalization form C, because the
// volumes macOS formats take a letter written as one composed character,
// such as é, and the same letter written as a base letter and a combining
// mark for one name. Elsewhere the two forms compare as written, because a
// volume there can keep them apart. The volume is not asked whether it takes
// the two forms for one name, as it is asked about letter case, because the
// question needs an existing folder whose name has a composed letter, and the
// path to the worktrees root seldom has one.
func volumeFold(root, goos string) func(string) string {
	foldCase := ignoresCase(root)
	oneForm := goos == "darwin"
	caser := cases.Fold()
	return func(path string) string {
		if foldCase {
			path = strings.ToLower(caser.String(path))
		}
		if oneForm {
			path = norm.NFC.String(path)
		}
		return path
	}
}

// ignoresCase reports whether the volume that holds path treats two names
// that differ only in letter case as one name. It finds the nearest folder at
// or above path that exists and whose name has a letter, and reports whether
// that name written in the other case reaches the same folder. A path with no
// such folder above it reports false. A volume mounted beneath that folder is
// taken to treat case as that folder's volume does.
func ignoresCase(path string) bool {
	for dir := filepath.Clean(path); ; dir = filepath.Dir(dir) {
		parent := filepath.Dir(dir)
		if parent == dir {
			return false
		}
		name := filepath.Base(dir)
		other := strings.ToUpper(name)
		if other == name {
			other = strings.ToLower(name)
		}
		if other == name {
			continue
		}
		here, err := os.Lstat(dir)
		if err != nil {
			continue
		}
		there, err := os.Lstat(filepath.Join(parent, other))
		return err == nil && os.SameFile(here, there)
	}
}
