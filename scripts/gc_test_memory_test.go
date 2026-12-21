package scripts_test

import (
	"regexp"
	"strings"
	"testing"
)

// TestGCTestMemoryBookingSkipsItsTestShards pins //cmd/gc:gc_test's
// resources:memory tag to the .bazelrc line that removes it from the target's
// test actions. --modify_execution_info removes a key only by its exact text,
// so a tag whose value changed alone would book that memory for every one of
// gc_test's test shards too, and Bazel would run them one at a time where it
// executes on its own host.
func TestGCTestMemoryBookingSkipsItsTestShards(t *testing.T) {
	const build, rc = "cmd/gc/BUILD.bazel", ".bazelrc"
	root := repoRoot(t)
	text := readFile(t, root, build)
	start := strings.Index(text, "go_test(\n    name = \"gc_test\",")
	if start < 0 {
		t.Fatalf("%s: no go_test named gc_test", build)
	}
	rule := text[start:]
	end := strings.Index(rule, "\n)\n")
	if end < 0 {
		t.Fatalf("%s: unterminated gc_test rule", build)
	}
	rule = rule[:end]
	var booked []string
	if tags := regexp.MustCompile(`(?m)^    tags = \[([^\]]*)\],$`).FindStringSubmatch(rule); tags != nil {
		for _, m := range regexp.MustCompile(`"(resources:memory:[^"]*)"`).FindAllStringSubmatch(tags[1], -1) {
			booked = append(booked, m[1])
		}
	}
	if len(booked) != 1 {
		t.Fatalf("%s: gc_test has memory tags %q; want one resources:memory:<MB> tag, which books memory for its compile and nogo actions", build, booked)
	}
	want := "--modify_execution_info=TestRunner=-" + booked[0]
	for _, opt := range parseBazelRC(readFile(t, root, rc)) {
		if opt.command == "build" && opt.config == "" && opt.flag == want {
			return
		}
	}
	t.Errorf("%s: no unconditional `build %s`; without it every test shard of gc_test books %s MB too", rc, want, strings.TrimPrefix(booked[0], "resources:memory:"))
}
