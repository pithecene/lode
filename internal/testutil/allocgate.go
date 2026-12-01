package testutil

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"testing/cryptotest"
)

// AllocGate bounds the allocations of one hot-path operation, by count and
// by bytes. The ceilings are the figures measured when the gate was last
// set: a change that allocates more fails the gate and must justify the
// increase, and a change that allocates less lowers the ceilings to the new
// figures (docs/BENCHMARKS.md §Allocation Gates). The byte ceiling catches a
// single oversized allocation, which the count does not. Setup prepares the
// operation and returns it.
type AllocGate struct {
	Name   string
	Allocs float64
	Bytes  uint64
	Setup  func(t *testing.T) func()
	// SeededFixtures marks an operation whose allocations depend on random
	// hex in its fixture, such as snapshot IDs and Volume block paths:
	// encoding/json/v2 caches decoded strings in slots chosen by their first
	// and last bytes, so how many decoded strings collide in that cache
	// varies with the hex. RunAllocGates measures such an operation once on
	// each fixture of fixtureSeeds, and every fixture must meet both
	// ceilings.
	SeededFixtures bool
}

// gateRuns is the number of measured runs of each operation.
const gateRuns = 100

// fixtureSeeds seed crypto/rand, through testing/cryptotest, for the
// fixtures of a gate with SeededFixtures. They are the first ten seeds,
// fixed before any was measured, so the corpus is not chosen by its
// figures. A seed fixes every random byte of its fixture, and the fixture
// then measures the same figures on every run. The seeded source allocates
// a buffer for each read (crypto/internal/fips140/drbg.Read), so an
// operation that draws random bytes while measured, such as a commit that
// names its snapshot, counts one allocation per draw that it does not
// count in production.
var fixtureSeeds = []uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}

// AllocGateCalls is the number of times RunAllocGates calls each operation:
// once to warm it, gateRuns+1 times in testing.AllocsPerRun (which warms it
// again), and gateRuns times to measure bytes. An operation that consumes
// prepared input, such as staged blocks, prepares this many.
const AllocGateCalls = 1 + (gateRuns + 1) + gateRuns

// RunAllocGates holds each gate's operation to its ceilings: once, or, for
// a gate with SeededFixtures, once on each fixture of fixtureSeeds. Each
// measurement runs its operation once before it is measured, so state built
// lazily on first use, such as a known head, is not counted. The race
// detector adds allocations of its own, so callers exclude race builds.
//
// Each measurement runs on one processor and starts with two garbage
// collections, which empty every sync.Pool: encoding/json/v2 keeps its
// string cache in pooled decoders and never clears it, so a pooled decoder
// would otherwise carry strings from earlier fixtures and earlier tests into
// the figure. The figures count the allocations of the whole test binary,
// and a collection that earlier tests leave pending would otherwise add to
// them. No collection runs during a measurement either: a collection empties
// the caches of sync.Pool, and the operation then allocates what it would
// have reused, by an amount that depends on when the collection falls. Each
// measurement logs the ceilings its figures call for, so `task gates`
// reports them without an edit to the gate table, and a seeded gate also
// logs the distribution of its fixtures.
func RunAllocGates(t *testing.T, gates []AllocGate) {
	t.Helper()
	for _, g := range gates {
		t.Run(g.Name, func(t *testing.T) {
			if !g.SeededFixtures {
				checkSample(t, g, measureSample(t, g))
				return
			}
			runSeededFixtures(t, g)
		})
	}
}

// runSeededFixtures measures g once on each fixture of fixtureSeeds, each in
// a subtest whose seeded randomness ends with it, and logs their
// distribution.
func runSeededFixtures(t *testing.T, g AllocGate) {
	t.Helper()
	allocs := make([]float64, 0, len(fixtureSeeds))
	for _, seed := range fixtureSeeds {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			cryptotest.SetGlobalRandom(t, seed)
			s := measureSample(t, g)
			allocs = append(allocs, s.allocs)
			checkSample(t, g, s)
		})
	}
	t.Logf("fixture allocations: %s", distribution(allocs))
}

// checkSample logs the ceilings that s calls for and fails t when s exceeds
// either of g's ceilings.
func checkSample(t *testing.T, g AllocGate, s gateSample) {
	t.Helper()
	t.Logf("measured ceilings: Allocs: %.0f, Bytes: %d", s.allocs, byteCeiling(s.bytes))
	if s.allocs > g.Allocs {
		t.Errorf("%s: %.0f allocations per run, ceiling %.0f", g.Name, s.allocs, g.Allocs)
	}
	if s.bytes > g.Bytes {
		t.Errorf("%s: %d bytes allocated per run, ceiling %d", g.Name, s.bytes, g.Bytes)
	}
}

// distribution describes measured figures by their minimum, median, and
// maximum, followed by every figure in measurement order.
func distribution(figures []float64) string {
	if len(figures) == 0 {
		return "none"
	}
	sorted := slices.Sorted(slices.Values(figures))
	median := sorted[len(sorted)/2]
	if len(sorted)%2 == 0 {
		median = (sorted[len(sorted)/2-1] + median) / 2
	}
	return fmt.Sprintf("min %.0f, median %g, max %.0f; %v", sorted[0], median, sorted[len(sorted)-1], figures)
}

// byteCeiling rounds a measured byte figure up to the next 64 bytes, the
// margin docs/BENCHMARKS.md §Allocation Gates allows for map growth in the
// in-memory store.
func byteCeiling(measured uint64) uint64 {
	return (measured + 63) / 64 * 64
}

// bytesPerRun returns the bytes that op allocates per run, averaged over
// gateRuns runs, as testing.AllocsPerRun counts objects.
func bytesPerRun(op func()) uint64 {
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	for range gateRuns {
		op()
	}
	runtime.ReadMemStats(&after)
	return (after.TotalAlloc - before.TotalAlloc) / gateRuns
}

// gateSample is one measurement of a gate: allocations and bytes per run.
type gateSample struct {
	allocs float64
	bytes  uint64
}

// measureSample prepares g's operation, warms it, and measures it once, on
// one processor and from empty pools.
func measureSample(t *testing.T, g AllocGate) gateSample {
	t.Helper()
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
	runtime.GC()
	runtime.GC()
	op := g.Setup(t)
	op()
	// A collection still runs on runtime.GC, but none starts on its own
	// until the sample restores the collector's target.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	runtime.GC()
	allocs := testing.AllocsPerRun(gateRuns, op)
	runtime.GC()
	return gateSample{allocs: allocs, bytes: bytesPerRun(op)}
}
