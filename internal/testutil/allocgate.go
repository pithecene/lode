package testutil

import (
	"math"
	"runtime"
	"runtime/debug"
	"testing"
)

// AllocGate bounds the allocations of one hot-path operation, by count and
// by bytes. The ceilings are the figures measured when the gate was last
// set. A gate passes when one of its samples meets both ceilings (see
// gateSamples); a change that fails the gate must justify the increase
// before the ceilings rise, and a change that allocates less lowers the
// ceilings to the new figures (docs/BENCHMARKS.md §Allocation Gates). The
// byte ceiling catches a single oversized allocation, which the count does
// not. Setup prepares the operation and returns it.
type AllocGate struct {
	Name   string
	Allocs float64
	Bytes  uint64
	Setup  func(t *testing.T) func()
}

// gateRuns is the number of measured runs of each operation.
const gateRuns = 100

// gateSamples is the number of independent measurements of each gate. Each
// sample prepares the operation afresh, and the gate passes when one sample
// meets both ceilings. Snapshot IDs and Volume block paths carry random hex,
// and encoding/json/v2 caches decoded strings in slots chosen by a hash of
// their first and last bytes, so how many decoded strings collide in that
// cache, and with it the allocation count, varies from one fixture to the
// next. A change that allocates more raises every sample, so it fails the
// gate once it lifts the best sample over a ceiling; a smaller increase, or
// one that only some fixtures incur, can still pass.
const gateSamples = 10

// AllocGateCalls is the number of times RunAllocGates calls each operation:
// once to warm it, gateRuns+1 times in testing.AllocsPerRun (which warms it
// again), and gateRuns times to measure bytes. An operation that consumes
// prepared input, such as staged blocks, prepares this many.
const AllocGateCalls = 1 + (gateRuns + 1) + gateRuns

// RunAllocGates holds each gate's operation to its ceilings, measured as the
// best of gateSamples independent samples: the sample with the fewest
// allocations among those that meet both ceilings, or among all samples
// when none does (see gateSamples). Each sample runs its operation once
// before it is measured, so state built lazily on first use, such as a
// known head, is not counted. The race detector adds
// allocations of its own, so callers exclude race builds. Each measurement starts after a garbage collection:
// the figures count the allocations of the whole test binary, and a
// collection that earlier tests leave pending otherwise adds to them. No
// collection runs during a measurement either: a collection empties the
// caches of sync.Pool, and the operation then allocates what it would have
// reused, by an amount that depends on when the collection falls. Each
// gate logs the ceilings its measured figures call for, so `task gates`
// reports them without an edit to the gate table.
func RunAllocGates(t *testing.T, gates []AllocGate) {
	t.Helper()
	for _, g := range gates {
		t.Run(g.Name, func(t *testing.T) {
			best, ok := bestSample(measureSamples(t, g), g.Allocs, g.Bytes)
			t.Logf("measured ceilings: Allocs: %.0f, Bytes: %d", best.allocs, byteCeiling(best.bytes))
			if ok {
				return
			}
			if best.allocs > g.Allocs {
				t.Errorf("%s: %.0f allocations per run, ceiling %.0f", g.Name, best.allocs, g.Allocs)
			}
			if best.bytes > g.Bytes {
				t.Errorf("%s: %d bytes allocated per run, ceiling %d", g.Name, best.bytes, g.Bytes)
			}
		})
	}
}

// byteCeiling rounds a measured byte figure up to the next 64 bytes, the
// margin docs/BENCHMARKS.md §Allocation Gates allows for map growth in the
// in-memory store.
func byteCeiling(measured uint64) uint64 {
	return (measured + 63) / 64 * 64
}

// bytesPerRun returns the bytes that op allocates per run, averaged over
// gateRuns runs on one processor, as testing.AllocsPerRun counts objects.
func bytesPerRun(op func()) uint64 {
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(1))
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

// measureSamples measures gateSamples samples, each on a freshly prepared
// operation.
func measureSamples(t *testing.T, g AllocGate) []gateSample {
	t.Helper()
	samples := make([]gateSample, 0, gateSamples)
	for range gateSamples {
		allocs, bytes := measureSample(t, g)
		samples = append(samples, gateSample{allocs: allocs, bytes: bytes})
	}
	return samples
}

// bestSample returns the sample a gate is judged by. Allocations and bytes
// stay paired: ok reports whether one sample meets both ceilings, and the
// returned sample is the fewest-allocation sample that does, or, when none
// does, the fewest-allocation sample overall.
func bestSample(samples []gateSample, maxAllocs float64, maxBytes uint64) (best gateSample, ok bool) {
	best = gateSample{allocs: math.Inf(1), bytes: math.MaxUint64}
	for _, s := range samples {
		meets := s.allocs <= maxAllocs && s.bytes <= maxBytes
		better := s.allocs < best.allocs || (s.allocs == best.allocs && s.bytes < best.bytes)
		if (meets && !ok) || (meets == ok && better) {
			best, ok = s, meets
		}
	}
	return best, ok
}

// measureSample prepares g's operation, warms it, and measures it once.
func measureSample(t *testing.T, g AllocGate) (allocs float64, bytes uint64) {
	t.Helper()
	op := g.Setup(t)
	op()
	// A collection still runs on runtime.GC, but none starts on its own
	// until the sample restores the collector's target.
	defer debug.SetGCPercent(debug.SetGCPercent(-1))
	runtime.GC()
	allocs = testing.AllocsPerRun(gateRuns, op)
	runtime.GC()
	return allocs, bytesPerRun(op)
}
