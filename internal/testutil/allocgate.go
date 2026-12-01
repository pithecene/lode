package testutil

import (
	"fmt"
	"runtime"
	"runtime/debug"
	"slices"
	"testing"
	"testing/cryptotest"
	"testing/synctest"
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
	// Seeds lists the fixtures of an operation whose allocations depend on
	// the snapshot IDs and Volume block paths in its fixture:
	// encoding/json/v2 caches decoded strings in slots chosen by their first
	// and last bytes, so how many decoded strings collide in that cache
	// varies with the clock and the random hex in those strings.
	// RunAllocGates measures the operation once per seed, with crypto/rand
	// seeded by it and the clock fixed, and every fixture must meet both
	// ceilings. A gate without Seeds measures one fixture with random hex.
	Seeds []uint64
}

// gateRuns is the number of measured runs of each operation.
const gateRuns = 100

// AllocGateCalls is the number of times RunAllocGates calls each operation:
// once to warm it, gateRuns+1 times in testing.AllocsPerRun (which warms it
// again), and gateRuns times to measure bytes. An operation that consumes
// prepared input, such as staged blocks, prepares this many.
const AllocGateCalls = 1 + (gateRuns + 1) + gateRuns

// CorpusSeeds returns the seeds 1 to 10, fixed before any was measured,
// followed by high, the seeds among 1 to 100 that measured a gate's highest
// figure. The first ten represent ordinary fixtures; the high seeds hold the
// gate at the fixture nearest its ceiling, so an increase too small to lift
// an ordinary fixture over the ceiling still fails.
func CorpusSeeds(high ...uint64) []uint64 {
	return append([]uint64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}, high...)
}

// RunAllocGates holds each gate's operation to its ceilings: once, or, for
// a gate with Seeds, once on each fixture. Each measurement runs its
// operation once before it is measured, so state built lazily on first use,
// such as a known head, is not counted. The race detector adds allocations
// of its own, so callers exclude race builds.
//
// A seeded fixture runs in a testing/synctest bubble, whose clock starts at
// midnight UTC 2000-01-01 whatever the date, with crypto/rand seeded through
// testing/cryptotest, so production code generates its snapshot IDs and
// block paths as it always does, from a reproducible clock and source. The
// seeded source allocates a buffer for each read
// (crypto/internal/fips140/drbg.Read), so an operation that draws random
// bytes while measured, such as a commit that names its snapshot, counts one
// allocation per draw that it does not count in production.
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
			if len(g.Seeds) == 0 {
				checkSample(t, g, measureSample(t, g))
				return
			}
			runSeededFixtures(t, g)
		})
	}
}

// runSeededFixtures measures g once per seed, each in a subtest whose bubble
// and seeded randomness end with it and which fails when its fixture exceeds
// a ceiling, then logs the distribution of the fixtures.
func runSeededFixtures(t *testing.T, g AllocGate) {
	t.Helper()
	samples := make([]gateSample, 0, len(g.Seeds))
	for _, seed := range g.Seeds {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				cryptotest.SetGlobalRandom(t, seed)
				s := measureSample(t, g)
				s.fixture = fmt.Sprintf("seed %d", seed)
				checkSample(t, g, s)
				samples = append(samples, s)
			})
		})
	}
	t.Logf("fixture allocations: %s", distribution(samples))
}

// checkSample logs the ceilings that s calls for and fails t for each
// ceiling that s exceeds.
func checkSample(t *testing.T, g AllocGate, s gateSample) {
	t.Helper()
	t.Logf("measured ceilings: Allocs: %.0f, Bytes: %d", s.allocs, byteCeiling(s.bytes))
	for _, v := range violations(g, []gateSample{s}) {
		t.Error(v)
	}
}

// violations returns one message for each ceiling that a sample exceeds.
// Every sample must meet both ceilings.
func violations(g AllocGate, samples []gateSample) []string {
	var out []string
	for _, s := range samples {
		if s.allocs > g.Allocs {
			out = append(out, fmt.Sprintf("%s%s: %.0f allocations per run, ceiling %.0f", g.Name, s.label(), s.allocs, g.Allocs))
		}
		if s.bytes > g.Bytes {
			out = append(out, fmt.Sprintf("%s%s: %d bytes allocated per run, ceiling %d", g.Name, s.label(), s.bytes, g.Bytes))
		}
	}
	return out
}

// distribution describes the allocation figures of samples by their
// minimum, median, and maximum, followed by every figure in measurement
// order.
func distribution(samples []gateSample) string {
	if len(samples) == 0 {
		return "none"
	}
	figures := make([]float64, 0, len(samples))
	for _, s := range samples {
		figures = append(figures, s.allocs)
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

// gateSample is one measurement of a gate: allocations and bytes per run,
// on the named fixture, or on a fixture with random hex when fixture is
// empty.
type gateSample struct {
	fixture string
	allocs  float64
	bytes   uint64
}

func (s gateSample) label() string {
	if s.fixture == "" {
		return ""
	}
	return " (" + s.fixture + ")"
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
