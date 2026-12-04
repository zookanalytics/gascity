package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/gastownhall/gascity/internal/api"
	"github.com/gastownhall/gascity/internal/config"
	"github.com/gastownhall/gascity/internal/runtime"
)

// bdWhereFakeBd answers `where` in the shape bd 1.3.4 prints it, recorded from
// `bd where` and `bd where --json`, with the store's own fields taken from the
// store gc pins through BEADS_DIR: the city store carries the prefix demo and
// the rig store fe. Like bd's where, it answers the same whatever positionals
// it is given. Every invocation is logged as "<store>|<argv>".
const bdWhereFakeBd = `#!/bin/sh
case "$1" in version) echo 'bd version 1.3.2 (test)'; exit 0 ;; esac
store=city prefix=demo
case "${BEADS_DIR}" in */frontend/.beads) store=rig prefix=fe ;; esac
printf '%s|%s\n' "$store" "$*" >> "${BD_CALL_LOG}"
case " $* " in *" where "*) ;; *) exit 0 ;; esac
case " $* " in
  *" --json "*) printf '{\n  "database_path": "%s/dolt",\n  "path": "%s",\n  "prefix": "%s",\n  "schema_version": 1\n}\n' "$BEADS_DIR" "$BEADS_DIR" "$prefix" ;;
  *) printf '%s\n  prefix: %s\n  database: %s/dolt\n' "$BEADS_DIR" "$prefix" "$BEADS_DIR" ;;
esac
`

// newBdWhereTestCity is newSingleExecTestCity with bdWhereFakeBd first on PATH.
// It returns the call log and the city directory.
func newBdWhereTestCity(t *testing.T) (log, cityDir string) {
	t.Helper()
	log = newSingleExecTestCity(t)
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "bd"), []byte(bdWhereFakeBd), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	return log, os.Getenv("GC_CITY_PATH")
}

// bdWherePrefixPrinted returns the prefix field of a `where` answer, in either
// of bd's forms, and fails when stdout holds anything beside that answer.
func bdWherePrefixPrinted(t *testing.T, stdout string, asJSON bool) string {
	t.Helper()
	if asJSON {
		var answer struct {
			Prefix string `json:"prefix"`
		}
		if err := json.Unmarshal([]byte(stdout), &answer); err != nil {
			t.Fatalf("stdout is not bd's JSON answer alone: %v\n%s", err, stdout)
		}
		return answer.Prefix
	}
	lines := strings.Split(strings.TrimSuffix(stdout, "\n"), "\n")
	if len(lines) != 3 || !strings.HasPrefix(lines[1], "  prefix: ") {
		t.Fatalf("stdout is not bd's answer alone:\n%s", stdout)
	}
	return strings.TrimPrefix(lines[1], "  prefix: ")
}

// TestGcBdWhereNamesTheStoreItsIDRoutesTo pins `gc bd where <id>`: bd's where
// runs once, in the store the id's prefix names, without the id, and its answer
// is the command's whole output. The caller's directory and GC_RIG do not
// decide the store.
func TestGcBdWhereNamesTheStoreItsIDRoutesTo(t *testing.T) {
	for _, tc := range []struct {
		name       string
		inRig      bool
		gcRig      string
		args       []string
		wantCall   string
		wantPrefix string
	}{
		{"a rig id from the city", false, "", []string{"where", "--json", "fe-abc"}, "rig|where --json", "fe"},
		{"a city id from the rig", true, "", []string{"where", "--json", "demo-abc"}, "city|where --json", "demo"},
		{"a city id under GC_RIG", false, "frontend", []string{"where", "--json", "demo-abc"}, "city|where --json", "demo"},
		{"a rig id with its flag after it", false, "", []string{"where", "fe-abc", "--json"}, "rig|where --json", "fe"},
		{"a rig id with a global flag before the verb", true, "", []string{"--json", "where", "fe-abc"}, "rig|--json where", "fe"},
		{"a city id in the human form", true, "frontend", []string{"where", "demo-abc"}, "city|where", "demo"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, cityDir := newBdWhereTestCity(t)
			if tc.inRig {
				setCwd(t, filepath.Join(cityDir, "frontend"))
			}
			t.Setenv("GC_RIG", tc.gcRig)
			var stdout, stderr bytes.Buffer
			if code := doBd(tc.args, &stdout, &stderr); code != 0 {
				t.Fatalf("doBd(%v) = %d, want 0; stderr=%q", tc.args, code, stderr.String())
			}
			if calls := singleExecBdCalls(t, log); len(calls) != 1 || calls[0] != tc.wantCall {
				t.Fatalf("bd invocations = %q, want exactly %q", calls, tc.wantCall)
			}
			if got := bdWherePrefixPrinted(t, stdout.String(), slices.Contains(tc.args, "--json")); got != tc.wantPrefix {
				t.Errorf("answered prefix = %q, want %q", got, tc.wantPrefix)
			}
		})
	}
}

// TestGcBdWhereRefusesAnIDNoSingleStoreOwns pins the refusal: an id whose
// prefix no one bound store owns has no store gc routes it to, so the command
// exits 1, says so on stderr and prints no store. Without the refusal bd would
// answer with the store the caller's directory or GC_RIG names.
func TestGcBdWhereRefusesAnIDNoSingleStoreOwns(t *testing.T) {
	origProbe := bdBeadExists
	t.Cleanup(func() { bdBeadExists = origProbe })
	bdBeadExists = func(string, *config.City, execStoreTarget, string) bool { return false }

	for _, tc := range []struct {
		name  string
		rigs  string
		gcRig string
		id    string
	}{
		{"a prefix no store carries", "", "", "zz-abc"},
		{"a prefix no store carries, under GC_RIG", "", "frontend", "zz-abc"},
		{"the prefix of a rig with no path binding", "\n[[rigs]]\nname = \"backend\"\nprefix = \"be\"\n", "", "be-abc"},
		{"a prefix two rigs share", "\n[[rigs]]\nname = \"mirror\"\npath = \"mirror\"\nprefix = \"fe\"\n", "", "fe-abc"},
		{"the city's prefix on a rig too", "\n[[rigs]]\nname = \"alpha\"\npath = \"alpha\"\nprefix = \"demo\"\n", "", "demo-abc"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, cityDir := newBdWhereTestCity(t)
			if tc.rigs != "" {
				cityToml := filepath.Join(cityDir, "city.toml")
				base, err := os.ReadFile(cityToml)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(cityToml, append(base, tc.rigs...), 0o644); err != nil {
					t.Fatal(err)
				}
				for _, dir := range []string{"mirror", "alpha"} {
					if err := os.MkdirAll(filepath.Join(cityDir, dir, ".beads"), 0o700); err != nil {
						t.Fatal(err)
					}
				}
			}
			t.Setenv("GC_RIG", tc.gcRig)
			var stdout, stderr bytes.Buffer
			if code := doBd([]string{"where", "--json", tc.id}, &stdout, &stderr); code != 1 {
				t.Fatalf("doBd(where %s) = %d, want 1; stdout=%q stderr=%q", tc.id, code, stdout.String(), stderr.String())
			}
			if stdout.Len() != 0 {
				t.Errorf("stdout = %q, want no store", stdout.String())
			}
			for _, want := range []string{tc.id, "no single bound store"} {
				if !strings.Contains(stderr.String(), want) {
					t.Errorf("stderr = %q, want it to name %q", stderr.String(), want)
				}
			}
			if calls := singleExecBdCalls(t, log); len(calls) != 0 {
				t.Errorf("bd invocations = %q, want none", calls)
			}
		})
	}
}

// TestGcBdWhereNamesTheStoreAnExplicitScopeChooses pins the explicit scopes.
// --rig, --city and a -C directory choose the store without the id's prefix,
// as they do for `gc bd show <id>`, so `where` names the store they choose and
// the prefix is not checked.
func TestGcBdWhereNamesTheStoreAnExplicitScopeChooses(t *testing.T) {
	for _, tc := range []struct {
		name     string
		args     func(cityDir string) []string
		wantCall func(cityDir string) string
	}{
		{
			"--rig beside a city id",
			func(string) []string { return []string{"--rig", "frontend", "where", "--json", "demo-abc"} },
			func(string) string { return "rig|where --json" },
		},
		{
			"--rig beside an id no store owns",
			func(string) []string { return []string{"--rig", "frontend", "where", "zz-abc"} },
			func(string) string { return "rig|where" },
		},
		{
			"--city beside a rig id",
			func(cityDir string) []string { return []string{"--city", cityDir, "where", "--json", "fe-abc"} },
			func(string) string { return "city|where --json" },
		},
		{
			"-C beside an id no store owns",
			func(cityDir string) []string {
				return []string{"-C", filepath.Join(cityDir, "frontend"), "where", "zz-abc"}
			},
			func(cityDir string) string { return "rig|-C " + filepath.Join(cityDir, "frontend") + " where" },
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, cityDir := newBdWhereTestCity(t)
			var stdout, stderr bytes.Buffer
			if code := doBd(tc.args(cityDir), &stdout, &stderr); code != 0 {
				t.Fatalf("doBd(%v) = %d, want 0; stderr=%q", tc.args(cityDir), code, stderr.String())
			}
			if calls := singleExecBdCalls(t, log); len(calls) != 1 || calls[0] != tc.wantCall(cityDir) {
				t.Fatalf("bd invocations = %q, want exactly %q", calls, tc.wantCall(cityDir))
			}
		})
	}
}

// TestGcBdWhereWithNoIDNamesTheCallersStore pins that `gc bd where` with no id
// still names the store the caller's scope resolves to.
func TestGcBdWhereWithNoIDNamesTheCallersStore(t *testing.T) {
	for _, tc := range []struct {
		name     string
		inRig    bool
		gcRig    string
		wantCall string
	}{
		{"from the city", false, "", "city|where --json"},
		{"from the rig", true, "", "rig|where --json"},
		{"under GC_RIG", false, "frontend", "rig|where --json"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			log, cityDir := newBdWhereTestCity(t)
			if tc.inRig {
				setCwd(t, filepath.Join(cityDir, "frontend"))
			}
			t.Setenv("GC_RIG", tc.gcRig)
			var stdout, stderr bytes.Buffer
			if code := doBd([]string{"where", "--json"}, &stdout, &stderr); code != 0 {
				t.Fatalf("doBd(where --json) = %d, want 0; stderr=%q", code, stderr.String())
			}
			if calls := singleExecBdCalls(t, log); len(calls) != 1 || calls[0] != tc.wantCall {
				t.Fatalf("bd invocations = %q, want exactly %q", calls, tc.wantCall)
			}
		})
	}
}

// TestBdWhereArgsRemovesTheIDAlone pins the argv bd runs: the `where` argv
// without the id, wherever the id stands and whatever flag value equals it. An
// id no store owns is refused unless the caller chose the store, by an explicit
// scope or by a -C directory in any spelling bd reads.
func TestBdWhereArgsRemovesTheIDAlone(t *testing.T) {
	cityPath := t.TempDir()
	cfg := &config.City{
		Workspace: config.Workspace{Name: "demo", Prefix: "demo"},
		Rigs:      []config.Rig{{Name: "frontend", Path: filepath.Join(cityPath, "frontend"), Prefix: "fe"}},
	}
	for _, tc := range []struct {
		name    string
		pinned  bool
		args    []string
		want    []string
		wantErr string
	}{
		{name: "the id alone", args: []string{"where", "fe-abc"}, want: []string{"where"}},
		{name: "a flag before the id", args: []string{"where", "--json", "fe-abc"}, want: []string{"where", "--json"}},
		{name: "a global flag before the verb", args: []string{"--json", "where", "demo-abc"}, want: []string{"--json", "where"}},
		{name: "a flag value equal to the id, before it", args: []string{"where", "--actor", "fe-abc", "fe-abc"}, want: []string{"where", "--actor", "fe-abc"}},
		{name: "a flag value equal to the id, after it", args: []string{"where", "fe-abc", "--actor", "fe-abc"}, want: []string{"where", "--actor", "fe-abc"}},
		{name: "a flag value equal to the id, with a flag between them", args: []string{"where", "--actor", "fe-abc", "--json", "fe-abc"}, want: []string{"where", "--actor", "fe-abc", "--json"}},
		{name: "no id", args: []string{"where", "--json"}, want: []string{"where", "--json"}},
		{name: "another verb", args: []string{"show", "zz-abc"}, want: []string{"show", "zz-abc"}},
		{name: "an explicit scope beside an id no store owns", pinned: true, args: []string{"where", "zz-abc"}, want: []string{"where"}},
		{name: "a -C directory beside an id no store owns", args: []string{"-C", "/elsewhere", "where", "zz-abc"}, want: []string{"-C", "/elsewhere", "where"}},
		{name: "an attached -C directory beside an id no store owns", args: []string{"-C/elsewhere", "where", "zz-abc"}, want: []string{"-C/elsewhere", "where"}},
		{name: "a -C= directory beside an id no store owns", args: []string{"where", "-C=/elsewhere", "zz-abc"}, want: []string{"where", "-C=/elsewhere"}},
		{name: "a --directory= directory beside an id no store owns", args: []string{"where", "--directory=/elsewhere", "zz-abc"}, want: []string{"where", "--directory=/elsewhere"}},
		{name: "a -C that is another flag's value, beside an id no store owns", args: []string{"where", "--actor", "-C", "zz-abc"}, wantErr: "no single bound store"},
		{name: "an empty directory beside an id no store owns", args: []string{"where", "--directory=", "zz-abc"}, wantErr: "no single bound store"},
		{name: "two ids", args: []string{"where", "fe-abc", "demo-abc"}, wantErr: "usage: gc bd where"},
		{name: "an id no store owns", args: []string{"where", "zz-abc"}, wantErr: "no single bound store"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := bdWhereArgs(cfg, cityPath, tc.pinned, tc.args)
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("bdWhereArgs(%q) = %q, %v; want an error naming %q", tc.args, got, err, tc.wantErr)
				}
				return
			}
			if err != nil || !slices.Equal(got, tc.want) {
				t.Fatalf("bdWhereArgs(%q) = %q, %v; want %q", tc.args, got, err, tc.want)
			}
		})
	}
}

// TestGcBdWhereOnASplitCityRefusesABeadTheBindingHolds pins that a bead a
// class binding holds gets the by-id door's refusal, which names the binding,
// and never a store: bd's where would name the work store, which does not hold
// the bead. A work id on the same city is still answered by bd's where.
func TestGcBdWhereOnASplitCityRefusesABeadTheBindingHolds(t *testing.T) {
	capture, resident, _ := unsetMetadataSplitCity(t, nil)
	// The door's own work-store reads also reach bd; only a where answers.
	whereCalls := func() []string {
		data, _ := os.ReadFile(capture)
		var calls []string
		for _, line := range strings.Split(string(data), "\n") {
			if strings.HasPrefix(line, "where") {
				calls = append(calls, line)
			}
		}
		return calls
	}
	var stdout, stderr bytes.Buffer
	if code := doBd([]string{"where", "--json", resident.ID}, &stdout, &stderr); code == 0 {
		t.Fatalf("doBd(where %s) exited 0; stdout=%q", resident.ID, stdout.String())
	}
	t.Logf("refusal: %s", stderr.String())
	for _, want := range []string{resident.ID, "class binding", "`gc bd where`"} {
		if !strings.Contains(stderr.String(), want) {
			t.Errorf("stderr = %q, want it to name %q", stderr.String(), want)
		}
	}
	if stdout.Len() != 0 {
		t.Errorf("stdout = %q, want no store", stdout.String())
	}
	if calls := whereCalls(); len(calls) != 0 {
		t.Errorf("bd's where ran for a bead the binding holds: %q", calls)
	}

	stdout.Reset()
	stderr.Reset()
	if code := doBd([]string{"where", "--json", "demo-abc"}, &stdout, &stderr); code != 0 {
		t.Fatalf("doBd(where demo-abc) = %d, want 0; stderr=%q", code, stderr.String())
	}
	if calls := whereCalls(); len(calls) != 1 || calls[0] != "where --json" {
		t.Errorf("bd's where invocations = %q, want the one without the id", calls)
	}
}

// TestGcBdWhereMakesNoSupervisorOrSessionCall pins that `gc bd where <id>`, in
// both its answers, is the passthrough alone: no request to the supervisor or
// the controller, no session provider, no tmux.
func TestGcBdWhereMakesNoSupervisorOrSessionCall(t *testing.T) {
	log, _ := newBdWhereTestCity(t)
	tmuxLog := filepath.Join(t.TempDir(), "tmux.log")
	installFakeTmux(t, `printf '%s\n' "$*" >> '`+tmuxLog+`'
exit 1`)
	var reached []string
	origAlive, origIdentity, origClient, origProvider := supervisorAliveHook, apiRouteControllerIdentityHook, apiRouteSupervisorClientHook, buildSessionProviderByName
	t.Cleanup(func() {
		supervisorAliveHook, apiRouteControllerIdentityHook, apiRouteSupervisorClientHook, buildSessionProviderByName = origAlive, origIdentity, origClient, origProvider
	})
	supervisorAliveHook = func() int {
		reached = append(reached, "supervisor socket")
		return 0
	}
	apiRouteControllerIdentityHook = func(string) controllerIdentityReply {
		reached = append(reached, "controller identity")
		return controllerIdentityReply{}
	}
	apiRouteSupervisorClientHook = func(string) *api.Client {
		reached = append(reached, "supervisor API client")
		return nil
	}
	buildSessionProviderByName = func(*config.City, string, config.SessionConfig, string, string) (runtime.Provider, error) {
		reached = append(reached, "session provider")
		return nil, errors.New("no session provider in this test")
	}

	var stdout, stderr bytes.Buffer
	if code := doBd([]string{"where", "--json", "fe-abc"}, &stdout, &stderr); code != 0 {
		t.Fatalf("doBd(where fe-abc) = %d, want 0; stderr=%q", code, stderr.String())
	}
	if code := doBd([]string{"where", "--json", "zz-abc"}, &stdout, &stderr); code != 1 {
		t.Fatalf("doBd(where zz-abc) = %d, want 1; stderr=%q", code, stderr.String())
	}
	if calls := singleExecBdCalls(t, log); len(calls) != 1 {
		t.Errorf("bd invocations = %q, want the one passthrough", calls)
	}
	if len(reached) != 0 {
		t.Errorf("gc bd where reached %q", reached)
	}
	if data, err := os.ReadFile(tmuxLog); err == nil {
		t.Errorf("gc bd where ran tmux: %q", data)
	}
}
