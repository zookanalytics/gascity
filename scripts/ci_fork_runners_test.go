package scripts_test

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// blacksmithOwnerInput is the context value a runs-on expression tests to tell
// the repository Blacksmith's runners serve from any other: the account id of
// the repository's owner, which a fork cannot share and a rename does not
// change. gastownhallOwnerID is the owner Blacksmith serves.
const blacksmithOwnerInput = "github.repository_owner_id"

// forkOwnerID stands in for any other owner: a fork keeps the repository name
// under another account.
const forkOwnerID = "1"

// TestForkPullRequestWorkflowsGetGitHubHostedRunners pins that a fork of this
// repository can run the workflows a pull request starts. Blacksmith's runners
// serve only the gastownhall owner's repository. A fork's job that names a
// Blacksmith label waits for a runner that never comes, and every job that
// needs it is skipped, so the fork's pull requests and pushes test nothing.
// Each runs-on in such a workflow that names a Blacksmith label must therefore
// resolve to a GitHub-hosted label under any other owner, whatever values its
// other inputs take, and still reach a Blacksmith label under gastownhall. A
// runs-on that reads the runner-policy job's outputs is runner_policy.py's
// choice, which test_runner_policy.py covers.
func TestForkPullRequestWorkflowsGetGitHubHostedRunners(t *testing.T) {
	var pullRequestWorkflows int
	for _, path := range workflowPaths(t, repoRoot(t)) {
		name := filepath.Base(path)
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			On   yaml.Node `yaml:"on"`
			Jobs map[string]struct {
				RunsOn yaml.Node `yaml:"runs-on"`
			} `yaml:"jobs"`
		}
		if err := yaml.Unmarshal(body, &doc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if !workflowTriggeredBy(doc.On, "pull_request", "pull_request_target") {
			continue
		}
		pullRequestWorkflows++
		for _, job := range slices.Sorted(maps.Keys(doc.Jobs)) {
			for _, value := range runsOnValues(doc.Jobs[job].RunsOn) {
				if err := blacksmithRunsOnProblem(value); err != nil {
					t.Errorf("%s jobs.%s.runs-on %q: %v", name, job, value, err)
				}
			}
		}
	}
	if pullRequestWorkflows == 0 {
		t.Fatal("no pull_request workflows found; the walk is broken")
	}
}

// setupBazelAction is the local action a job that runs Bazel sets it up with.
const setupBazelAction = "./.github/actions/setup-bazel"

// TestForkBazelJobsRunOnTheWorkersRelease pins the runner a fork gives a job
// that runs Bazel. A fork's own CI runs the hermetic toolchain and the tests
// it links on that runner, in place of an rbe-west worker (bazel.yml's mode
// local, review-formulas' shard), and they load the shared libraries of the
// workers' release, the os line of tools/rbe/worker-env.txt. A label that
// names no release, such as ubuntu-latest, moves to a newer release when
// GitHub moves it, and the job then fails to link or to load its tests'
// libraries. So every job with a setup-bazel step must resolve under a fork's
// owner, whatever values its other inputs take, to the GitHub-hosted label
// of the workers' release.
func TestForkBazelJobsRunOnTheWorkersRelease(t *testing.T) {
	root := repoRoot(t)
	want := workersReleaseRunner(t, root)
	var bazelJobs int
	for _, path := range workflowPaths(t, root) {
		name := filepath.Base(path)
		body, err := os.ReadFile(path)
		if err != nil {
			t.Fatal(err)
		}
		var doc struct {
			Jobs map[string]struct {
				RunsOn yaml.Node `yaml:"runs-on"`
				Steps  []struct {
					Uses string `yaml:"uses"`
				} `yaml:"steps"`
			} `yaml:"jobs"`
		}
		if err := yaml.Unmarshal(body, &doc); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		for _, id := range slices.Sorted(maps.Keys(doc.Jobs)) {
			job := doc.Jobs[id]
			runsBazel := false
			for _, step := range job.Steps {
				runsBazel = runsBazel || step.Uses == setupBazelAction
			}
			if !runsBazel {
				continue
			}
			bazelJobs++
			for _, value := range runsOnValues(job.RunsOn) {
				labels, err := forkRunsOnLabels(value)
				if err != nil {
					t.Errorf("%s jobs.%s.runs-on %q: %v", name, id, value, err)
					continue
				}
				for _, label := range labels {
					if label != want {
						t.Errorf("%s jobs.%s.runs-on %q resolves to %q in a fork, want %s, the workers' release (%s)", name, id, value, label, want, rbeWorkerEnvManifest)
					}
				}
			}
		}
	}
	if bazelJobs == 0 {
		t.Fatalf("no job uses %s; the walk is broken", setupBazelAction)
	}
}

// workersReleaseRunner returns the GitHub-hosted label of the rbe-west
// workers' release, ubuntu-<version> for the manifest's line
// "os ubuntu <version>".
func workersReleaseRunner(t *testing.T, root string) string {
	t.Helper()
	for _, line := range strings.Split(readFile(t, root, rbeWorkerEnvManifest), "\n") {
		if version, ok := strings.CutPrefix(line, "os ubuntu "); ok {
			return "ubuntu-" + version
		}
	}
	t.Fatalf("%s has no os ubuntu line", rbeWorkerEnvManifest)
	return ""
}

// forkRunsOnLabels returns, sorted, every label a runs-on value resolves to
// under a fork's owner, over every combination of its other inputs.
func forkRunsOnLabels(value string) ([]string, error) {
	contexts, err := runsOnContexts(value)
	if err != nil {
		return nil, err
	}
	var labels []string
	for _, ctx := range contexts {
		ctx[blacksmithOwnerInput] = forkOwnerID
		label, err := resolveRunsOn(value, ctx)
		if err != nil {
			return nil, err
		}
		if !slices.Contains(labels, label) {
			labels = append(labels, label)
		}
	}
	slices.Sort(labels)
	return labels, nil
}

func TestForkRunsOnLabels(t *testing.T) {
	for _, tc := range []struct {
		value string
		want  []string
	}{
		{"ubuntu-24.04", []string{"ubuntu-24.04"}},
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-24.04' }}", []string{"ubuntu-24.04"}},
		{"${{ github.repository_owner_id != '255961667' && 'ubuntu-24.04' || (matrix.lane == 'unit' || matrix.lane == 'acceptance') && 'blacksmith-8vcpu-ubuntu-2404' || 'blacksmith-4vcpu-ubuntu-2404' }}", []string{"ubuntu-24.04"}},
		// A label that moves with GitHub is reported as written.
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-latest' }}", []string{"ubuntu-latest"}},
		// Another input picks between two fork labels: both are reported.
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || needs.gate.outputs.mode == 'remote' && 'ubuntu-24.04' || 'ubuntu-latest' }}", []string{"ubuntu-24.04", "ubuntu-latest"}},
	} {
		got, err := forkRunsOnLabels(tc.value)
		if err != nil {
			t.Errorf("forkRunsOnLabels(%q): %v", tc.value, err)
			continue
		}
		if !slices.Equal(got, tc.want) {
			t.Errorf("forkRunsOnLabels(%q) = %q, want %q", tc.value, got, tc.want)
		}
	}
}

// workflowPaths returns every workflow file under root's .github/workflows.
func workflowPaths(t *testing.T, root string) []string {
	t.Helper()
	var paths []string
	for _, pattern := range []string{"*.yml", "*.yaml"} {
		matches, err := filepath.Glob(filepath.Join(root, ".github", "workflows", pattern))
		if err != nil {
			t.Fatal(err)
		}
		paths = append(paths, matches...)
	}
	return paths
}

// blacksmithRunsOnProblem resolves a runs-on value that names a Blacksmith
// label under every combination of its inputs, once with blacksmithOwnerInput
// set to a fork's owner and once to gastownhallOwnerID. It reports a
// combination that gives a fork no GitHub-hosted label, or a value that never
// reaches Blacksmith under gastownhall. A value that names no Blacksmith label
// is fine.
func blacksmithRunsOnProblem(value string) error {
	if !strings.Contains(value, "blacksmith-") {
		return nil
	}
	contexts, err := runsOnContexts(value)
	if err != nil {
		return err
	}
	reachesBlacksmith := false
	for _, ctx := range contexts {
		ctx[blacksmithOwnerInput] = forkOwnerID
		label, err := resolveRunsOn(value, ctx)
		if err != nil {
			return err
		}
		if label == "" || strings.Contains(label, "blacksmith") {
			return fmt.Errorf("resolves to %q under owner id %s with inputs %v; a fork has no Blacksmith runner, so select one only when %s == '%s'", label, forkOwnerID, ctx, blacksmithOwnerInput, gastownhallOwnerID)
		}
		ctx[blacksmithOwnerInput] = gastownhallOwnerID
		if label, err = resolveRunsOn(value, ctx); err == nil && strings.HasPrefix(label, "blacksmith-") {
			reachesBlacksmith = true
		}
	}
	if !reachesBlacksmith {
		return fmt.Errorf("never resolves to a Blacksmith label when %s is '%s'", blacksmithOwnerInput, gastownhallOwnerID)
	}
	return nil
}

func TestBlacksmithRunsOnProblem(t *testing.T) {
	for _, tc := range []struct {
		value string
		ok    bool
	}{
		{"ubuntu-latest", true},
		{"${{ needs.runner-policy.outputs.runner_2vcpu }}", true},
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-latest' }}", true},
		// The repository's name is not the switch: a fork keeps the name.
		{"${{ github.repository == 'gastownhall/gascity' && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-latest' }}", false},
		{"${{ github.repository_owner_id == '255961667' && (needs.gate.outputs.mode == 'remote' && 'blacksmith-2vcpu-ubuntu-2404' || 'blacksmith-16vcpu-ubuntu-2404') || 'ubuntu-latest' }}", true},
		{"${{ github.repository_owner_id != '255961667' && 'ubuntu-latest' || needs.gate.outputs.mode == 'remote' && 'blacksmith-2vcpu-ubuntu-2404' || 'blacksmith-16vcpu-ubuntu-2404' }}", true},
		// A literal Blacksmith label strands every fork run.
		{"blacksmith-2vcpu-ubuntu-2404", false},
		// A fork gets Blacksmith whenever the mode is not remote.
		{"${{ needs.gate.outputs.mode == 'remote' && 'ubuntu-latest' || 'blacksmith-16vcpu-ubuntu-2404' }}", false},
		// The repository test is bypassed when the mode is remote.
		{"${{ (github.repository_owner_id == '255961667' || needs.rbe.outputs.mode == 'remote') && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-latest' }}", false},
		// Both arms name Blacksmith.
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || 'blacksmith-4vcpu-ubuntu-2404' }}", false},
		// The fallback is an input that can be empty or a Blacksmith label.
		{"${{ github.repository_owner_id == '255961667' && 'blacksmith-2vcpu-ubuntu-2404' || inputs.runner }}", false},
		// A wrong owner id moves the canonical repository off Blacksmith.
		{"${{ github.repository_owner_id == '25596166' && 'blacksmith-2vcpu-ubuntu-2404' || 'ubuntu-latest' }}", false},
	} {
		err := blacksmithRunsOnProblem(tc.value)
		if tc.ok && err != nil {
			t.Errorf("blacksmithRunsOnProblem(%q) = %v, want nil", tc.value, err)
		}
		if !tc.ok && err == nil {
			t.Errorf("blacksmithRunsOnProblem(%q) = nil, want a problem", tc.value)
		}
	}
}

// oneTestAtATimeLanes are the lanes bazel.yml's lane job runs one test at a
// time in mode local.
var oneTestAtATimeLanes = []string{"acceptance", "integration"}

// TestForkOneTestAtATimeLanes pins how bazel.yml's lane job runs
// oneTestAtATimeLanes in mode local. Its bazel test step passes
// --local_test_jobs=1 to them there and to no other lane or mode, and the
// job's timeout-minutes is longer there than for the same lane in any other
// mode. The job's comments say why. The step runs with a stub bazel for each
// lane a dispatch starts in each mode.
func TestForkOneTestAtATimeLanes(t *testing.T) {
	wf := readMultiLaneWorkflow(t)
	var step *multiLaneStep
	for i, s := range wf.Jobs["lane"].Steps {
		if s.ID == "test" {
			step = &wf.Jobs["lane"].Steps[i]
		}
	}
	if step == nil {
		t.Fatal("bazel.yml's lane job has no test step")
	}
	var limits struct {
		Jobs map[string]struct {
			TimeoutMinutes string `yaml:"timeout-minutes"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, repoRoot(t), bazelMultiLaneWorkflow)), &limits); err != nil {
		t.Fatal(err)
	}
	lanes := multiLaneRBEStep(t, wf, "lanes")
	localLimit, elsewhereLimit := map[string]int{}, map[string]int{}
	for _, mode := range multiLaneModes {
		raw, _, out, err := multiLaneLanesFull(t, lanes.Run, "workflow_dispatch", mode, "false", "")
		if err != nil {
			t.Fatalf("mode %s: Lanes step: %v\n%s", mode, err, out)
		}
		var entries []map[string]any
		if err := json.Unmarshal([]byte(raw), &entries); err != nil {
			t.Fatalf("mode %s: lanes %q: %v", mode, raw, err)
		}
		started := map[string]bool{}
		for _, entry := range entries {
			lane, _ := entry["lane"].(string)
			oneAtATime := slices.Contains(oneTestAtATimeLanes, lane)
			local := mode == "local" && oneAtATime
			started[lane] = true
			ctx := map[string]any{
				"matrix.lane":            lane,
				"matrix.cmd":             entry["cmd"],
				"matrix.evidence-only":   entry["evidence-only"],
				"needs.rbe.outputs.mode": mode,
			}
			minutes, err := strconv.Atoi(interpolateGHTyped(t, limits.Jobs["lane"].TimeoutMinutes, ctx))
			if err != nil {
				t.Fatalf("mode %s, lane %s: lane job timeout-minutes %q: %v", mode, lane, limits.Jobs["lane"].TimeoutMinutes, err)
			}
			if local {
				localLimit[lane] = minutes
			} else if oneAtATime {
				elsewhereLimit[lane] = max(elsewhereLimit[lane], minutes)
			}

			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			if err := os.Mkdir(bin, 0o755); err != nil {
				t.Fatal(err)
			}
			argv := filepath.Join(dir, "argv")
			stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"$BAZEL_STUB_ARGV\"\n"
			if err := os.WriteFile(filepath.Join(bin, "bazel"), []byte(stub), 0o755); err != nil {
				t.Fatal(err)
			}
			env := map[string]string{
				"PATH":                bin + string(os.PathListSeparator) + os.Getenv("PATH"),
				"BAZEL_STUB_ARGV":     argv,
				"RUNNER_TEMP":         dir,
				"GITHUB_STEP_SUMMARY": filepath.Join(dir, "summary"),
			}
			for k, v := range step.Env {
				env[k] = interpolateGHTyped(t, v, ctx)
			}
			if out, err := runWorkflowStepScript(t, dir, step.Run, env); err != nil {
				t.Fatalf("mode %s, lane %s: the test step: %v\n%s", mode, lane, err, out)
			}
			body, err := os.ReadFile(argv)
			if err != nil {
				t.Fatalf("mode %s, lane %s: the test step did not run bazel: %v", mode, lane, err)
			}
			var jobs []string
			for _, arg := range strings.Split(strings.TrimSpace(string(body)), "\n") {
				if strings.HasPrefix(arg, "--local_test_jobs") {
					jobs = append(jobs, arg)
				}
			}
			var want []string
			if local {
				want = []string{"--local_test_jobs=1"}
			}
			if !slices.Equal(jobs, want) {
				t.Errorf("mode %s, lane %s: the test step passes %q to bazel, want %q", mode, lane, jobs, want)
			}
		}
		for _, lane := range oneTestAtATimeLanes {
			if mode == "local" && !started[lane] {
				t.Errorf("mode local: a dispatch starts no %s lane (lanes %s), so this test checks nothing there", lane, raw)
			}
		}
	}
	for _, lane := range oneTestAtATimeLanes {
		if elsewhereLimit[lane] == 0 {
			t.Errorf("no mode but local starts the %s lane, so this test compares its limit with nothing", lane)
		} else if localLimit[lane] <= elsewhereLimit[lane] {
			t.Errorf("lane job timeout-minutes: %d for the %s lane in mode local, up to %d for it in the other modes; one test at a time takes the lane longer, so mode local needs the longer limit", localLimit[lane], lane, elsewhereLimit[lane])
		}
	}
}

// workflowTriggeredBy reports whether a workflow's `on` names any of events,
// in its string, list or mapping form.
func workflowTriggeredBy(on yaml.Node, events ...string) bool {
	switch on.Kind {
	case yaml.ScalarNode:
		return slices.Contains(events, on.Value)
	case yaml.SequenceNode:
		for _, item := range on.Content {
			if slices.Contains(events, item.Value) {
				return true
			}
		}
	case yaml.MappingNode:
		for i := 0; i < len(on.Content); i += 2 {
			if slices.Contains(events, on.Content[i].Value) {
				return true
			}
		}
	}
	return false
}

// runsOnValues returns the strings a job's runs-on holds: a label or
// expression, a list of them, or a mapping's group and labels.
func runsOnValues(node yaml.Node) []string {
	switch node.Kind {
	case yaml.ScalarNode:
		return []string{node.Value}
	case yaml.SequenceNode:
		var values []string
		for _, item := range node.Content {
			values = append(values, runsOnValues(*item)...)
		}
		return values
	case yaml.MappingNode:
		var values []string
		for i := 0; i+1 < len(node.Content); i += 2 {
			values = append(values, runsOnValues(*node.Content[i+1])...)
		}
		return values
	}
	return nil
}

// runsOnContexts returns a context for every combination of the inputs value
// reads, each input unset or set to one of the literals value compares with.
// blacksmithOwnerInput is left for the caller to set.
func runsOnContexts(value string) ([]map[string]string, error) {
	inputs, literals, err := runsOnInputs(value)
	if err != nil {
		return nil, err
	}
	combinations := 1
	for range inputs {
		combinations *= len(literals) + 1
		if combinations > 1<<16 {
			return nil, fmt.Errorf("reads %d inputs, too many to check every combination", len(inputs))
		}
	}
	contexts := make([]map[string]string, 0, combinations)
	for n := range combinations {
		ctx := map[string]string{}
		for i, rest := 0, n; i < len(inputs); i, rest = i+1, rest/(len(literals)+1) {
			if choice := rest % (len(literals) + 1); choice > 0 {
				ctx[inputs[i]] = literals[choice-1]
			}
		}
		contexts = append(contexts, ctx)
	}
	return contexts, nil
}

// runsOnInputs returns the context values every ${{ }} in value reads, other
// than blacksmithOwnerInput, and the string literals it compares them with.
func runsOnInputs(value string) (inputs, literals []string, err error) {
	for _, match := range ghInterpolation.FindAllStringSubmatch(value, -1) {
		toks, err := ghTokenize(match[1])
		if err != nil {
			return nil, nil, err
		}
		for _, tok := range toks {
			switch tok.kind {
			case "string":
				if !slices.Contains(literals, tok.val) {
					literals = append(literals, tok.val)
				}
			case "ident":
				if _, numErr := strconv.ParseFloat(tok.val, 64); numErr == nil {
					continue
				}
				switch tok.val {
				case "true", "false", "null", blacksmithOwnerInput:
					continue
				}
				if !slices.Contains(inputs, tok.val) {
					inputs = append(inputs, tok.val)
				}
			}
		}
	}
	return inputs, literals, nil
}

// resolveRunsOn interpolates every ${{ }} in value under ctx.
func resolveRunsOn(value string, ctx map[string]string) (string, error) {
	var firstErr error
	resolved := ghInterpolation.ReplaceAllStringFunc(value, func(expr string) string {
		v, err := evalGHExpr(expr, ctx)
		if err != nil && firstErr == nil {
			firstErr = fmt.Errorf("evaluating %s: %w", expr, err)
		}
		return ghString(v)
	})
	return resolved, firstErr
}

// TestForkReviewFormulaTestsRunOneAtATime pins how review-formulas.yml's
// review-formulas-shard job runs its tests in each mode. The job's bazel test
// step passes --local_test_jobs=1 in mode local and leaves modes cache and
// remote at Bazel's default, and the job's timeout-minutes is longest in mode
// local. The job's comments say why.
func TestForkReviewFormulaTestsRunOneAtATime(t *testing.T) {
	const job = "review-formulas-shard"
	wf := readCriticalPathWorkflow(t, "review-formulas.yml")
	var step *ciCriticalPathStep
	for i, s := range wf.Jobs[job].Steps {
		if strings.Contains(s.Run, "bazel test --config=ci --config=integration-review-formulas") {
			step = &wf.Jobs[job].Steps[i]
		}
	}
	if step == nil {
		t.Fatalf("review-formulas.yml's %s job has no bazel test step", job)
	}
	var limits struct {
		Jobs map[string]struct {
			TimeoutMinutes string `yaml:"timeout-minutes"`
		} `yaml:"jobs"`
	}
	if err := yaml.Unmarshal([]byte(readFile(t, repoRoot(t), ".github/workflows/review-formulas.yml")), &limits); err != nil {
		t.Fatal(err)
	}
	limit := map[string]int{}
	for _, mode := range []string{"local", "cache", "remote"} {
		ctx := map[string]string{"needs.gate.outputs.mode": mode}
		minutes, err := strconv.Atoi(interpolateGH(t, limits.Jobs[job].TimeoutMinutes, ctx))
		if err != nil {
			t.Fatalf("mode %s: %s job timeout-minutes %q: %v", mode, job, limits.Jobs[job].TimeoutMinutes, err)
		}
		limit[mode] = minutes

		dir := t.TempDir()
		bin := filepath.Join(dir, "bin")
		if err := os.Mkdir(bin, 0o755); err != nil {
			t.Fatal(err)
		}
		argv := filepath.Join(dir, "argv")
		stub := "#!/bin/sh\nprintf '%s\\n' \"$@\" >\"$BAZEL_STUB_ARGV\"\n"
		if err := os.WriteFile(filepath.Join(bin, "bazel"), []byte(stub), 0o755); err != nil {
			t.Fatal(err)
		}
		env := map[string]string{
			"PATH":            bin + string(os.PathListSeparator) + os.Getenv("PATH"),
			"BAZEL_STUB_ARGV": argv,
		}
		for k, v := range step.Env {
			env[k] = interpolateGH(t, v, ctx)
		}
		if out, err := runWorkflowStepScript(t, dir, step.Run, env); err != nil {
			t.Fatalf("mode %s: %s step: %v\n%s", mode, step.Name, err, out)
		}
		body, err := os.ReadFile(argv)
		if err != nil {
			t.Fatalf("mode %s: %s step did not run bazel: %v", mode, step.Name, err)
		}
		var jobs []string
		for _, arg := range strings.Split(strings.TrimSpace(string(body)), "\n") {
			if strings.HasPrefix(arg, "--local_test_jobs") {
				jobs = append(jobs, arg)
			}
		}
		want := map[string][]string{"local": {"--local_test_jobs=1"}}[mode]
		if !slices.Equal(jobs, want) {
			t.Errorf("mode %s: %s step passes %q to bazel, want %q", mode, step.Name, jobs, want)
		}
	}
	if limit["local"] <= max(limit["cache"], limit["remote"]) {
		t.Errorf("%s job timeout-minutes: mode local %d, cache %d, remote %d; mode local runs the tests one at a time and needs the longest limit", job, limit["local"], limit["cache"], limit["remote"])
	}
}
