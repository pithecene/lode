//go:build !race

// The race detector adds allocations of its own, so this test, which runs
// allocation gates, runs only without it.

package testutil_test

import (
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/pithecene/lode/internal/testutil"
)

// runnerChildEnv tells the test binary that it runs as the child of
// TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling.
const runnerChildEnv = "LODE_ALLOCGATE_RUNNER_CHILD"

var runnerSink *[16]byte

// A seed whose fixture exceeds a ceiling fails its own subtest, a seed that
// meets the ceilings passes, and the gate fails. The gates run in a child
// test binary, so the parent observes the outcome of each subtest.
func TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling(t *testing.T) {
	testutil.Serial(t, "sets the process-wide crypto/rand source and measures allocations")
	if os.Getenv(runnerChildEnv) == "1" {
		testutil.RunAllocGates(t, []testutil.AllocGate{{Name: "gate", Allocs: 0, Bytes: 1 << 20, Seeds: []uint64{1, 2}, Setup: allocatingFirstSetup()}})
		return
	}
	cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling$", "-test.v", "-test.count=1")
	cmd.Env = append(os.Environ(), runnerChildEnv+"=1")
	out, err := cmd.CombinedOutput()
	if err == nil {
		t.Errorf("child passed, want the gate to fail:\n%s", out)
	}
	for _, want := range []string{
		"--- FAIL: TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling/gate/seed_1 ",
		"--- PASS: TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling/gate/seed_2 ",
		"--- FAIL: TestRunAllocGates_FailsOnlyTheSeedOverItsCeiling/gate ",
		"gate (seed 1): 1 allocations per run, ceiling 0",
	} {
		if !strings.Contains(string(out), want) {
			t.Errorf("child output lacks %q:\n%s", want, out)
		}
	}
}

// allocatingFirstSetup returns a Setup whose first operation allocates one
// object per run and whose later operations allocate none, so the first
// seed exceeds a ceiling of zero and the second meets it.
func allocatingFirstSetup() func(*testing.T) func() {
	calls := 0
	return func(*testing.T) func() {
		calls++
		if calls == 1 {
			return func() { runnerSink = new([16]byte) }
		}
		return func() {}
	}
}
