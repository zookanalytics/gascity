package scripts_test

import (
	"regexp"
	"strings"
	"testing"
)

// goFormatTestCPUs is the cpu tag the root BUILD.bazel gives
// //:go_format_test.
const goFormatTestCPUs = "8"

// TestGoFormatTestReservesItsFormattersCPUs pins //:go_format_test's cpu tag,
// and checks that scripts/check-go-format.sh still sizes its formatter pool
// as the tag's comment in the root BUILD.bazel assumes.
func TestGoFormatTestReservesItsFormattersCPUs(t *testing.T) {
	const build, script = "BUILD.bazel", "scripts/check-go-format.sh"
	root := repoRoot(t)
	text := readFile(t, root, build)
	start := strings.Index(text, "sh_test(\n    name = \"go_format_test\",")
	if start < 0 {
		t.Fatalf("%s: no sh_test named go_format_test", build)
	}
	rule := text[start:]
	end := strings.Index(rule, "\n)\n")
	if end < 0 {
		t.Fatalf("%s: unterminated go_format_test rule", build)
	}
	rule = rule[:end]
	var booked []string
	if tags := regexp.MustCompile(`(?m)^    tags = \[([^\]]*)\],$`).FindStringSubmatch(rule); tags != nil {
		for _, m := range regexp.MustCompile(`"cpu:(\d+)"`).FindAllStringSubmatch(tags[1], -1) {
			booked = append(booked, m[1])
		}
	}
	if len(booked) != 1 || booked[0] != goFormatTestCPUs {
		t.Errorf("%s: go_format_test has cpu tags %q; %s runs a formatter process on every CPU of its host, so want tags = [\"cpu:%s\"]", build, booked, script, goFormatTestCPUs)
	}
	body := readFile(t, root, script)
	if !regexp.MustCompile(`(?m)^jobs="\$\(getconf _NPROCESSORS_ONLN[ )]`).MatchString(body) || !strings.Contains(body, `xargs -0 -n 64 -P "$jobs"`) {
		t.Errorf("%s: no longer runs its formatters on every CPU of its host (jobs from getconf _NPROCESSORS_ONLN, then xargs -P \"$jobs\"); decide go_format_test's cpu tag against how many processes it runs now", script)
	}
}
