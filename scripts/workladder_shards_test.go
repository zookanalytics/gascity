package scripts_test

import (
	"path/filepath"
	"regexp"
	"strconv"
	"testing"
)

// workladderSuite is the unit lane's //internal/workladder:workladder_test,
// whose property sims each run for seconds to minutes.
var workladderSuite = shardedGoTest{
	build:      "internal/workladder/BUILD.bazel",
	rule:       "workladder_test",
	dir:        "internal/workladder",
	heavyTests: "internal/workladder/heavy_tests.txt",
	tags:       map[string]bool{"linux": true, "amd64": true},
}

// TestWorkladderShardsKeepHeavyTestsApart guards workladder_test's shards
// against the medium timeout (300 s): with two or three of the sims in
// internal/workladder/heavy_tests.txt in one shard, a loaded worker ran that
// shard past 300 s (ga-9yad1bw0).
func TestWorkladderShardsKeepHeavyTestsApart(t *testing.T) {
	checkHeavyTestsApart(t, workladderSuite)
}

// TestWorkladderShardsReserveTheSimsCPUs guards workladder_test's cpu tag:
// each shard reserves as many CPUs as forEachN's worker cap, so a sim run
// locally gets the CPUs its goroutines use instead of the one Bazel reserves
// for a test without the tag.
func TestWorkladderShardsReserveTheSimsCPUs(t *testing.T) {
	root := repoRoot(t)
	rule := goTestRule(t, readFile(t, root, workladderSuite.build), workladderSuite.build, workladderSuite.rule)
	source := filepath.Join(workladderSuite.dir, "property_test.go")
	caps := regexp.MustCompile(`min\(runtime\.GOMAXPROCS\(0\), (\d+)\)`).FindAllStringSubmatch(readFile(t, root, source), -1)
	if len(caps) != 1 {
		t.Fatalf("%s: want forEachN's one min(runtime.GOMAXPROCS(0), <cap>) worker count, found %d; decide workladder_test's cpu tag against how forEachN picks its workers now", source, len(caps))
	}
	workers, err := strconv.Atoi(caps[0][1])
	if err != nil {
		t.Fatalf("%s: forEachN's worker cap %q: %v", source, caps[0][1], err)
	}
	var booked []string
	if tags := regexp.MustCompile(`(?m)^    tags = \[([^\]]*)\],$`).FindStringSubmatch(rule); tags != nil {
		for _, m := range regexp.MustCompile(`"cpu:(\d+)"`).FindAllStringSubmatch(tags[1], -1) {
			booked = append(booked, m[1])
		}
	}
	if len(booked) != 1 || booked[0] != strconv.Itoa(workers) {
		t.Errorf("%s: %s has cpu tags %q; forEachN runs each sim on up to %d goroutines, so want tags = [\"cpu:%d\"]", workladderSuite.build, workladderSuite.rule, booked, workers, workers)
	}
}
