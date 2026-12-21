package workdir

import (
	"errors"
	"fmt"
	"path/filepath"
	"sort"
	"strconv"
	"strings"

	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/pathutil"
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
// identity the config gives a session of the agent: its own, each named
// session it backs, and the members of its pool when it runs numbered
// instances (sessionIdentities and laterNumberedMembers). A folder that
// depends on a name given at run time, such as a session made by hand under
// another alias, is not checked. An identity whose work_dir does not expand
// is skipped, because session startup fails on the same error and no session
// works there. Paths compare after symlink resolution
// (pathutil.NormalizePathForCompare).
//
// Every finding is reported. Each names the agent that prunes the folder, the
// folder, and the agent or named session that works in it.
func ValidatePrunedWorkDirIsolation(cityPath string, cfg *config.City) error {
	if cfg == nil || !cfg.Daemon.AutoPruneWorkerDirEnabled() {
		return nil
	}
	cityName := CityName(cityPath, cfg)
	root := pathutil.NormalizePathForCompare(WorktreesRoot(cityPath))

	type folder struct {
		agent string
		id    sessionIdentity
		path  string
		key   string
	}
	var pruned, used []folder
	add := func(a config.Agent, ids []sessionIdentity) {
		for _, id := range ids {
			path, err := ResolveWorkDirPathStrict(cityPath, cityName, id.name, a, cfg.Rigs)
			if err != nil {
				continue
			}
			f := folder{agent: a.QualifiedName(), id: id, path: path, key: pathutil.NormalizePathForCompare(path)}
			used = append(used, f)
			if id.prunes && f.key != root && lexicallyWithin(root, f.key) {
				pruned = append(pruned, f)
			}
		}
	}
	for i := range cfg.Agents {
		add(cfg.Agents[i], sessionIdentities(cfg.Agents[i], cfg.NamedSessions))
	}
	paths := make([]string, len(used))
	for i := range used {
		paths[i] = used[i].path
	}
	for i := range cfg.Agents {
		add(cfg.Agents[i], laterNumberedMembers(cfg.Agents[i], paths))
	}

	var errs []error
	reported := make(map[[4]string]bool)
	for _, p := range pruned {
		for _, u := range used {
			if !lexicallyWithin(p.key, u.key) {
				continue
			}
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

// sessionIdentity is a name a session of an agent runs under, whether a
// configured named session runs under it, and whether that session prunes
// its folder when it closes.
type sessionIdentity struct {
	name   string
	named  bool
	prunes bool
}

// sessionIdentities lists the identities a's config gives its sessions: its
// own, each named session it backs, and the pool members poolMembers names
// when it runs numbered instances (SupportsExpandedSessionIdentities).
// Session startup resolves a named session's work_dir under the named
// session's identity, and a pool slot's under its member's name.
//
// With prune_worker_dir set, every one of those sessions prunes its folder or
// none does. Unset, a pool session prunes its folder and any other keeps it.
// An agent that runs numbered instances runs its pool sessions under member
// names. A single-identity agent runs its pool seat under its own identity,
// unless a named session backs the agent: the reconciler collapses that seat
// onto the named session, which keeps its folder.
func sessionIdentities(a config.Agent, named []config.NamedSession) []sessionIdentity {
	own := a.QualifiedName()
	expands := a.SupportsExpandedSessionIdentities()
	pool := a.SupportsGenericEphemeralSessions()

	ownNamed := false
	var namedIdentities []string
	for i := range named {
		if named[i].TemplateQualifiedName() != own {
			continue
		}
		if name := named[i].QualifiedName(); name == own {
			ownNamed = true
		} else {
			namedIdentities = append(namedIdentities, name)
		}
	}
	backed := ownNamed || len(namedIdentities) > 0
	ids := []sessionIdentity{{name: own, named: ownNamed, prunes: prunesFolder(a, pool && !expands && !backed)}}
	for _, name := range namedIdentities {
		ids = append(ids, sessionIdentity{name: name, named: true, prunes: prunesFolder(a, false)})
	}
	if expands {
		for _, member := range poolMembers(a) {
			ids = append(ids, poolMemberIdentity(a, member))
		}
	}
	return ids
}

// poolMembers names the members of a's pool that the check resolves before
// any other, under the names the controller gives a fresh pool slot (cmd/gc
// freshPoolSlotUpperBound and poolInstanceName). A namepool's members are its
// loaded names, as many of them as poolSlotBound allows. A numbered pool's is
// its first member, "<name>-1". laterNumberedMembers names the rest of a
// numbered pool that the check needs.
func poolMembers(a config.Agent) []string {
	names := a.NamepoolNames
	if len(names) == 0 {
		return []string{a.Name + "-1"}
	}
	if upper, bounded := poolSlotBound(a); bounded && upper < len(names) {
		names = names[:upper]
	}
	return names
}

// laterNumberedMembers names each member of a's numbered pool past the first
// whose name, "<name>-<n>", occurs in paths, up to poolSlotBound. No other
// member needs checking. Members' folders differ only where the work_dir
// renders the member's name, through {{.Agent}} or {{.AgentBase}}. So the path
// of a folder that holds a member's folder, or lies beneath it, names that
// member, unless the folder does the same with the first member's folder,
// which the check resolves already.
func laterNumberedMembers(a config.Agent, paths []string) []sessionIdentity {
	if !a.SupportsExpandedSessionIdentities() || len(a.NamepoolNames) > 0 {
		return nil
	}
	upper, bounded := poolSlotBound(a)
	prefix := a.Name + "-"
	seen := make(map[int]bool)
	var slots []int
	for _, path := range paths {
		for rest := path; ; {
			i := strings.Index(rest, prefix)
			if i < 0 {
				break
			}
			rest = rest[i+len(prefix):]
			digits := len(rest) - len(strings.TrimLeft(rest, "0123456789"))
			n, err := strconv.Atoi(rest[:digits])
			if err != nil || n < 2 || (bounded && n > upper) || seen[n] {
				continue
			}
			seen[n] = true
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
