package workdir

import (
	"errors"
	"fmt"
	"path/filepath"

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
// session it backs, and two synthetic pool instances when it runs numbered
// instances, as ValidatePoolWorkDirIsolation probes. A folder that depends on
// a name given at run time, such as a session made by hand under another
// alias, is not checked. An identity whose work_dir does not expand is
// skipped, because session startup fails on the same error and no session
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
	for i := range cfg.Agents {
		a := cfg.Agents[i]
		for _, id := range sessionIdentities(a, cfg.NamedSessions) {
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
// own, each named session it backs, and two synthetic pool instances when it
// runs numbered instances (SupportsExpandedSessionIdentities). Session
// startup resolves a named session's work_dir under the named session's
// identity, and a pool slot's under its instance name.
//
// With prune_worker_dir set, every one of those sessions prunes its folder or
// none does. Unset, a pool session prunes its folder and any other keeps it.
// An agent that runs numbered instances runs its pool sessions under instance
// names. A single-identity agent runs its pool seat under its own identity,
// unless a named session backs the agent: the reconciler collapses that seat
// onto the named session, which keeps its folder.
func sessionIdentities(a config.Agent, named []config.NamedSession) []sessionIdentity {
	own := a.QualifiedName()
	expands := a.SupportsExpandedSessionIdentities()
	pool := a.SupportsGenericEphemeralSessions()
	prunes := func(poolSession bool) bool {
		if a.PruneWorkerDir != nil {
			return *a.PruneWorkerDir
		}
		return poolSession
	}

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
	ids := []sessionIdentity{{name: own, named: ownNamed, prunes: prunes(pool && !expands && !backed)}}
	for _, name := range namedIdentities {
		ids = append(ids, sessionIdentity{name: name, named: true, prunes: prunes(false)})
	}
	if expands {
		for _, suffix := range []string{"-1", "-2"} {
			ids = append(ids, sessionIdentity{name: a.QualifiedInstanceName(a.Name + suffix), prunes: prunes(pool)})
		}
	}
	return ids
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
