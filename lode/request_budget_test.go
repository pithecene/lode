package lode_test

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"testing"

	"github.com/go-openapi/testify/v2/assert"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
)

type budgetFixture struct {
	mem       lode.RangeStore
	meter     *testutil.RequestMeter
	root      *lode.Root
	readRoot  *lode.ReadRoot
	ds        *lode.Records[lode.D]
	targetRun string
	otherIDs  []lode.SnapshotID
}

func newBudgetFixture(tb testing.TB, totalSnapshots int) budgetFixture {
	tb.Helper()
	const targetSnapshots = 5
	ctx := tb.Context()
	mem := lode.NewMemory()
	meter := testutil.NewRequestMeter(mem)

	layout := lode.Hive("source", "category", "day", "run_id", "event_type")
	root := lode.Open(lode.Use[lode.Store](meter))
	readRoot := lode.OpenReadOnly(lode.Use[lode.Store](meter))

	ds, err := root.Records(ctx, "quarry", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		tb.Fatalf("Records: %v", err)
	}

	const targetRun = "run-target"
	var otherIDs []lode.SnapshotID
	for i := range totalSnapshots {
		runID := fmt.Sprintf("run-%05d", i/5)
		eventType := "item"
		if i%2 == 1 {
			eventType = "artifact"
		}
		if i < targetSnapshots {
			runID = targetRun
		}
		snap, err := ds.Write(ctx, lode.R(lode.D{
			"source":     "shop",
			"category":   "catalog",
			"day":        "2026-11-28",
			"run_id":     runID,
			"event_type": eventType,
			"seq":        i,
		}), lode.D{"run_id": runID})
		if err != nil {
			tb.Fatalf("Write(%d): %v", i, err)
		}
		if i >= targetSnapshots {
			otherIDs = append(otherIDs, snap.ID)
		}
	}

	meter.Reset()
	return budgetFixture{
		mem:       mem,
		meter:     meter,
		root:      root,
		readRoot:  readRoot,
		ds:        ds,
		targetRun: targetRun,
		otherIDs:  otherIDs,
	}
}

func TestRequestBudget_SelectiveReadBaseline(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name      string
		snapshots int
		wantPages int64
	}{
		{name: "100 snapshots", snapshots: 100, wantPages: 1},
		{name: "400 snapshots", snapshots: 400, wantPages: 2},
	}

	for _, c := range cases {
		f := newBudgetFixture(t, c.snapshots)
		ctx := t.Context()

		// Baseline unfiltered enumeration: the path a consumer takes because
		// canonical-first partition manifests can omit interrupted commits.
		unfiltered := f.meter.Measure(func() {
			view, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](),
				lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
			if err != nil {
				t.Fatalf("%s: open view: %v", c.name, err)
			}
			matched := 0
			for m, err := range view.Manifests(ctx, lode.PartitionPath{}, lode.ManifestListOptions{Prefetch: 16}) {
				if err != nil {
					t.Fatalf("%s: Manifests: %v", c.name, err)
				}
				for _, obj := range m.Manifest.Objects {
					rc, err := view.OpenDecompressed(ctx, m.Manifest, obj)
					if err != nil {
						t.Fatalf("%s: OpenDecompressed: %v", c.name, err)
					}
					_, err = io.Copy(io.Discard, rc)
					errs.DiscardClose(rc)
					if err != nil {
						t.Fatalf("%s: read object: %v", c.name, err)
					}
				}
				matched++
			}
			if matched != c.snapshots {
				t.Errorf("%s: matched %d manifests, want %d", c.name, matched, c.snapshots)
			}
		})

		if unfiltered.Lists != 1 || unfiltered.ListPages != c.wantPages {
			t.Errorf("%s unfiltered: Lists=%d ListPages=%d, want Lists=1 ListPages=%d",
				c.name, unfiltered.Lists, unfiltered.ListPages, c.wantPages)
		}
		if unfiltered.MetadataGets < int64(c.snapshots)+2 {
			t.Errorf("%s unfiltered: MetadataGets=%d, want >= %d", c.name, unfiltered.MetadataGets, c.snapshots+2)
		}

		// Leaf-partition Manifests already scopes its object listing to the
		// leaf partition, except for the global expired/ tombstone listing.
		leafPart, err := lode.ParsePartitionPath("source=shop/category=catalog/day=2026-11-28/run_id=run-target/event_type=item")
		if err != nil {
			t.Fatal(err)
		}
		leafStats := f.meter.Measure(func() {
			view, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](),
				lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
			if err != nil {
				t.Fatalf("%s: open view: %v", c.name, err)
			}
			count := 0
			for _, err := range view.Manifests(ctx, leafPart, lode.ManifestListOptions{}) {
				if err != nil {
					t.Fatalf("%s: leaf Manifests: %v", c.name, err)
				}
				count++
			}
			if count != 3 {
				t.Errorf("%s: leaf Manifests count=%d, want 3", c.name, count)
			}
		})
		if leafStats.MetadataGets != 6 {
			t.Errorf("%s leaf: MetadataGets=%d, want 6 (2 open + 1 pointer + 3 manifests)", c.name, leafStats.MetadataGets)
		}
	}
}

func TestRequestBudget_GlobalFallbackBaseline(t *testing.T) {
	t.Parallel()
	f := newBudgetFixture(t, 350)
	ctx := t.Context()

	view, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](),
		lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
	if err != nil {
		t.Fatal(err)
	}

	// 1. Absent snapshot lookup currently falls back to history.Find (full dataset List).
	absentID := lode.SnapshotID("1799000000000000001-0123456789abcdef")
	missStats := f.meter.Measure(func() {
		_, err := view.Snapshot(ctx, absentID)
		if !errors.Is(err, lode.ErrNotFound) {
			t.Fatalf("Snapshot(absent) = %v, want ErrNotFound", err)
		}
	})
	if missStats.Lists != 1 || missStats.ListedKeys <= 350 {
		t.Errorf("Snapshot(absent) baseline: Lists=%d ListedKeys=%d, want 1 full dataset List", missStats.Lists, missStats.ListedKeys)
	}

	// 2. Explicit-ID Expire currently lists the entire dataset to discover partition copies.
	expireStats := f.meter.Measure(func() {
		rep, err := f.ds.Expire(ctx, lode.ExpireRequest{IDs: f.otherIDs[:2]})
		if err != nil || len(rep.Expired) != 2 {
			t.Fatalf("Expire(IDs) = %+v, %v; want 2 expired", rep, err)
		}
	})
	if expireStats.Lists != 1 || expireStats.ListedKeys <= 350 {
		t.Errorf("Expire(IDs) baseline: Lists=%d ListedKeys=%d, want 1 full dataset List", expireStats.Lists, expireStats.ListedKeys)
	}

	// 3. Pending non-first head currently triggers full dataset List on OpenView and Open.
	headSnap, err := view.Latest(ctx)
	if err != nil {
		t.Fatal(err)
	}
	pendingID := "1799000000000000099-fedcba9876543210"
	if err := f.mem.CompareAndSwap(ctx, "datasets/quarry/latest", string(headSnap.ID), pendingID); err != nil {
		t.Fatalf("advance to pending head: %v", err)
	}

	pendingViewStats := f.meter.Measure(func() {
		_, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](),
			lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
		if err != nil {
			t.Fatalf("OpenView under pending head: %v", err)
		}
	})
	if pendingViewStats.Lists != 1 || pendingViewStats.ListedKeys <= 350 {
		t.Errorf("OpenView(pending head) baseline: Lists=%d ListedKeys=%d, want 1 full dataset List",
			pendingViewStats.Lists, pendingViewStats.ListedKeys)
	}

	pendingWriterStats := f.meter.Measure(func() {
		_, err := f.root.Records(ctx, "quarry", lode.JSONL[lode.D](),
			lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
		if err != nil {
			t.Fatalf("Open writer under pending head: %v", err)
		}
	})
	if pendingWriterStats.Lists != 1 || pendingWriterStats.ListedKeys <= 350 {
		t.Errorf("OpenWriter(pending head) baseline: Lists=%d ListedKeys=%d, want 1 full dataset List",
			pendingWriterStats.Lists, pendingWriterStats.ListedKeys)
	}

	// Restore head pointer cleanly for subsequent checks.
	if err := f.mem.CompareAndSwap(ctx, "datasets/quarry/latest", pendingID, string(headSnap.ID)); err != nil {
		t.Fatal(err)
	}
}

func TestRequestBudget_TombstoneInventoryAndConcurrentPrefetch(t *testing.T) {
	t.Parallel()
	f := newBudgetFixture(t, 80)
	ctx := t.Context()

	// Seed 25 synthetic tombstones to verify leaf Manifests currently lists expired/.
	for i := range 25 {
		tombKey := fmt.Sprintf("datasets/quarry/expired/1700000000000000%03d-0123456789abcdef", i)
		if err := f.mem.Put(ctx, tombKey, bytes.NewReader([]byte("{}"))); err != nil {
			t.Fatal(err)
		}
	}

	view, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](),
		lode.WithLayout(lode.Hive("source", "category", "day", "run_id", "event_type")))
	if err != nil {
		t.Fatal(err)
	}
	leafPart, err := lode.ParsePartitionPath("source=shop/category=catalog/day=2026-11-28/run_id=run-target/event_type=item")
	if err != nil {
		t.Fatal(err)
	}

	tombStats := f.meter.Measure(func() {
		for _, err := range view.Manifests(ctx, leafPart, lode.ManifestListOptions{}) {
			if err != nil {
				t.Fatalf("Manifests: %v", err)
			}
		}
	})
	if tombStats.Lists != 2 || tombStats.ListedKeys < 25 {
		t.Errorf("Manifests with tombstones baseline: Lists=%d ListedKeys=%d, want Lists=2 and >=25 listed keys",
			tombStats.Lists, tombStats.ListedKeys)
	}

	// Concurrent readers with Prefetch each spin up independent worker pools.
	f.meter.SetOnCall(func(op, _ string) {
		if op == "Get" {
			runtime.Gosched()
		}
	})
	var concStats testutil.RequestStats
	assert.NoGoRoutineLeak(t, func() {
		concStats = f.meter.Measure(func() {
			var wg sync.WaitGroup
			for range 3 {
				wg.Go(func() {
					for _, err := range view.Manifests(ctx, lode.PartitionPath{}, lode.ManifestListOptions{Prefetch: 16}) {
						if err != nil {
							t.Errorf("concurrent Manifests: %v", err)
							return
						}
					}
				})
			}
			wg.Wait()
		})
	})
	if concStats.MetadataGets < 3*80 {
		t.Errorf("concurrent MetadataGets = %d, want >= %d", concStats.MetadataGets, 3*80)
	}
}

func BenchmarkSelectiveRetrieval_RequestBudget(b *testing.B) {
	for _, total := range []int{100, 1000} {
		b.Run(fmt.Sprintf("snapshots=%d", total), func(b *testing.B) {
			f := newBudgetFixture(b, total)
			ctx := b.Context()
			layout := lode.Hive("source", "category", "day", "run_id", "event_type")

			var totalLists, totalPages, totalGets, totalMetaBytes int64
			b.ResetTimer()
			for b.Loop() {
				stats := f.meter.Measure(func() {
					view, err := f.readRoot.Records(ctx, "quarry", lode.JSONL[lode.D](), lode.WithLayout(layout))
					if err != nil {
						b.Fatal(err)
					}
					for m, err := range view.Manifests(ctx, lode.PartitionPath{}, lode.ManifestListOptions{Prefetch: 32}) {
						if err != nil {
							b.Fatal(err)
						}
						for _, obj := range m.Manifest.Objects {
							if !strings.Contains(obj.Path, "/run_id="+f.targetRun+"/") {
								continue
							}
							rc, err := view.OpenDecompressed(ctx, m.Manifest, obj)
							if err != nil {
								b.Fatal(err)
							}
							_, err = io.Copy(io.Discard, rc)
							errs.DiscardClose(rc)
							if err != nil {
								b.Fatal(err)
							}
						}
					}
				})
				totalLists += stats.Lists
				totalPages += stats.ListPages
				totalGets += stats.Gets
				totalMetaBytes += stats.MetadataBytes
			}
			n := float64(b.N)
			b.ReportMetric(float64(totalLists)/n, "lists/op")
			b.ReportMetric(float64(totalPages)/n, "s3_pages/op")
			b.ReportMetric(float64(totalGets)/n, "gets/op")
			b.ReportMetric(float64(totalMetaBytes)/n, "meta_bytes/op")
		})
	}
}
