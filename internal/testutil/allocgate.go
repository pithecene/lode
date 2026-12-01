package testutil

import (
	"math"
	"runtime"
	"runtime/debug"
	"testing"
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
}

// gateRuns is the number of measured runs of each operation.
const gateRuns = 100

// gateSamples is the number of independent measurements of each gate. Each
// sample prepares the operation afresh, and the gate holds the smallest
// figure to its ceiling. Snapshot IDs carry a random nonce, and
// encoding/json/v2 caches decoded strings in slots chosen by a hash of their
// first and last bytes, so how many decoded IDs collide in that cache, and
// with it the allocation count, varies from one fixture to the next. A change
// that allocates more raises every sample, the smallest included, so the
// minimum still catches it.
const gateSamples = 10

// AllocGateCalls is the number of times RunAllocGates calls each operation:
// once to warm it, gateRuns+1 times in testing.AllocsPerRun (which warms it
// again), and gateRuns times to measure bytes. An operation that consumes
// prepared input, such as staged blocks, prepares this many.
const AllocGateCalls = 1 + (gateRuns + 1) + gateRuns

// RunAllocGates holds each gate's operation to its ceilings, measured as the
// smallest of gateSamples independent samples (see gateSamples). Each sample
// runs its operation once before it is measured, so state built lazily on
// first use, such as a known head, is not counted. The race detector adds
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
			allocs, bytes := measureGate(t, g)
			t.Logf("measured ceilings: Allocs: %.0f, Bytes: %d", allocs, byteCeiling(bytes))
			if allocs > g.Allocs {
				t.Errorf("%s: %.0f allocations per run, ceiling %.0f", g.Name, allocs, g.Allocs)
			}
			if bytes > g.Bytes {
				t.Errorf("%s: %d bytes allocated per run, ceiling %d", g.Name, bytes, g.Bytes)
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

// measureGate returns the smallest allocation count and byte figure of
// gateSamples samples, each on a freshly prepared operation.
func measureGate(t *testing.T, g AllocGate) (allocs float64, bytes uint64) {
	t.Helper()
	allocs, bytes = math.Inf(1), math.MaxUint64
	for range gateSamples {
		a, b := measureSample(t, g)
		allocs, bytes = min(allocs, a), min(bytes, b)
	}
	return allocs, bytes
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
