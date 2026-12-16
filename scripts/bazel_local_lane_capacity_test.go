package scripts_test

import (
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// A lane that executes on its runner (modes cache and local, and a fork lane
// that fell back to the read-only cache) runs Bazel's actions there, so the
// runner must hold the lane's largest actions and the lane must fit the job's
// time limit. These tests pin bazel.yml's swap step for such a lane and the
// lane job's time limit in mode local.

const (
	bazelLaneSwapStep = "Swap for locally executed actions"
	// bazelLocalLaneIf is the condition of the lane steps a lane needs
	// exactly when it executes on its runner (TestBazelMultiLaneForkFallback
	// pins it on the Go steps).
	bazelLocalLaneIf = "needs.rbe.outputs.mode == 'cache' || needs.rbe.outputs.mode == 'local' || steps.bazel-fallback.outcome == 'success'"
)

// bazelLaneFreeAfterSwap is `free -m` as GitHub's standard runner for a
// public repository (ubuntu-24.04: 16 GB of RAM and the image's 3 GB swap
// file) printed it with a 24 GB swap file added.
const bazelLaneFreeAfterSwap = `               total        used        free      shared  buff/cache   available
Mem:           15983        1354       11848          49        3155       14629
Swap:          27647           0       27647
`

// bazelLaneSwapStubs stand in for the commands the swap step runs. Each logs
// its arguments to $STUB_LOG; fallocate creates its file, as the real one does
// before it allocates, and exits $FALLOCATE_EXIT, swapon exits $SWAPON_EXIT,
// and sudo runs its arguments, so the step's chmod is the real one.
var bazelLaneSwapStubs = map[string]string{
	"sudo": "#!/bin/sh\nexec \"$@\"\n",
	"fallocate": "#!/bin/sh\necho \"fallocate $*\" >>\"$STUB_LOG\"\n" +
		"for f; do :; done\n: >\"$f\"\nexit \"${FALLOCATE_EXIT:-0}\"\n",
	"mkswap": "#!/bin/sh\necho \"mkswap $*\" >>\"$STUB_LOG\"\n",
	"swapon": "#!/bin/sh\necho \"swapon $*\" >>\"$STUB_LOG\"\nexit \"${SWAPON_EXIT:-0}\"\n",
	"free":   "#!/bin/sh\necho \"free $*\" >>\"$STUB_LOG\"\ncat <<'EOF'\n" + bazelLaneFreeAfterSwap + "EOF\n",
}

// TestBazelLaneSwapForLocalExecution: the lane job adds a 24 GB swap file
// before its bazel command exactly when the lane executes on its runner, and
// a runner that cannot add it removes the file and runs the lane without it,
// with a warning that says so. No other step adds swap.
func TestBazelLaneSwapForLocalExecution(t *testing.T) {
	wf := readMultiLaneWorkflow(t)
	var step *multiLaneStep
	swapAt, testAt := -1, -1
	for id, job := range wf.Jobs {
		for i, s := range job.Steps {
			if id == "lane" && s.Name == bazelLaneSwapStep {
				if step != nil {
					t.Fatalf("%s: two %q steps in the lane job", bazelMultiLaneWorkflow, bazelLaneSwapStep)
				}
				step, swapAt = &job.Steps[i], i
				continue
			}
			if id == "lane" && s.ID == "test" {
				testAt = i
			}
			if strings.Contains(s.Run, "swapon") {
				t.Errorf("%s job %s step %q adds swap; only the lane's %q may", bazelMultiLaneWorkflow, id, s.Name, bazelLaneSwapStep)
			}
		}
	}
	if step == nil {
		t.Fatalf("%s: the lane job has no %q step", bazelMultiLaneWorkflow, bazelLaneSwapStep)
	}
	if testAt < 0 || swapAt > testAt {
		t.Errorf("lane step %q is step %d, the bazel command (id test) step %d; the swap must come first", bazelLaneSwapStep, swapAt, testAt)
	}
	if step.If != bazelLocalLaneIf {
		t.Errorf("lane step %q if %q, want %q: a lane that executes on its runner, and no other", bazelLaneSwapStep, step.If, bazelLocalLaneIf)
	}

	for _, c := range []struct {
		name          string
		env           map[string]string
		calls         []string
		swapOn, warns bool
	}{
		{
			name:   "added",
			calls:  []string{"fallocate -l 24G {swap}", "mkswap {swap}", "swapon {swap}", "free -m"},
			swapOn: true,
		},
		{
			name:  "no room for the file",
			env:   map[string]string{"FALLOCATE_EXIT": "1"},
			calls: []string{"fallocate -l 24G {swap}"},
			warns: true,
		},
		{
			name:  "swapon refused",
			env:   map[string]string{"SWAPON_EXIT": "1"},
			calls: []string{"fallocate -l 24G {swap}", "mkswap {swap}", "swapon {swap}"},
			warns: true,
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := t.TempDir()
			bin := filepath.Join(dir, "bin")
			temp := filepath.Join(dir, "runner-temp")
			for _, d := range []string{bin, temp} {
				if err := os.Mkdir(d, 0o755); err != nil {
					t.Fatal(err)
				}
			}
			for name, body := range bazelLaneSwapStubs {
				if err := os.WriteFile(filepath.Join(bin, name), []byte(body), 0o755); err != nil {
					t.Fatal(err)
				}
			}
			log := filepath.Join(dir, "calls.log")
			env := map[string]string{
				"PATH":        bin + string(os.PathListSeparator) + os.Getenv("PATH"),
				"RUNNER_TEMP": temp,
				"STUB_LOG":    log,
			}
			for k, v := range c.env {
				env[k] = v
			}
			out, err := runWorkflowStepScript(t, dir, step.Run, env)
			if err != nil {
				t.Fatalf("step %q failed: %v\n%s", bazelLaneSwapStep, err, out)
			}

			swap := filepath.Join(temp, "bazel-lane.swap")
			var want []string
			for _, call := range c.calls {
				want = append(want, strings.ReplaceAll(call, "{swap}", swap))
			}
			logged, err := os.ReadFile(log)
			if err != nil {
				t.Fatal(err)
			}
			if got := strings.Split(strings.TrimSuffix(string(logged), "\n"), "\n"); !slices.Equal(got, want) {
				t.Errorf("commands %q, want %q\n%s", got, want, out)
			}
			info, err := os.Stat(swap)
			switch {
			case c.swapOn && err != nil:
				t.Fatal(err)
			case c.swapOn:
				if mode := info.Mode().Perm(); mode != 0o600 {
					t.Errorf("swap file mode %s, want 0600", strconv.FormatUint(uint64(mode), 8))
				}
				if !strings.Contains(out, "swap: 24 GB at "+swap) || !strings.Contains(out, "Swap:          27647") {
					t.Errorf("output does not name the swap file and the runner's memory:\n%s", out)
				}
			case err == nil:
				t.Errorf("%s is still there; a file that did not become swap takes the lane's disk", swap)
			case !os.IsNotExist(err):
				t.Fatal(err)
			}
			if warned := strings.Contains(out, "::warning title=no swap for this lane::"); warned != c.warns {
				t.Errorf("warning %v, want %v:\n%s", warned, c.warns, out)
			}
		})
	}
}

// TestBazelLaneTimeLimitFitsLocalExecution: in mode local the runner executes
// the whole unit lane itself, 100 to 145 minutes on GitHub's standard runner,
// so the lane job's time limit is 240 minutes there and 90 in every other
// mode.
func TestBazelLaneTimeLimitFitsLocalExecution(t *testing.T) {
	lane := readMultiLaneWorkflow(t).Jobs["lane"]
	for _, c := range []struct {
		mode string
		want float64
	}{
		{"local", 240},
		{"remote", 90},
		{"cache", 90},
		{"fork-ro", 90},
		{"fork-rw", 90},
	} {
		v, err := evalGHExprTyped(lane.TimeoutMinutes, map[string]any{"needs.rbe.outputs.mode": c.mode})
		if err != nil {
			t.Fatalf("lane timeout-minutes %q: %v", lane.TimeoutMinutes, err)
		}
		if got, ok := v.(float64); !ok || got != c.want {
			t.Errorf("mode %s: lane timeout-minutes %q is %v, want %v", c.mode, lane.TimeoutMinutes, v, c.want)
		}
	}
}
