package testutil_test

import (
	"bytes"
	"context"
	"io"
	"math"
	"strconv"
	"sync"
	"testing"

	"github.com/go-openapi/testify/v2/assert"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
)

func TestRequestMeter_CountsPaginationAndBytes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	meter := testutil.NewRequestMeter(lode.NewMemory())
	meter.SetPageSize(3)

	for i := range 7 {
		key := "datasets/ds/partitions/p=" + strconv.Itoa(i) + "/segments/s1/data/data"
		if err := meter.Put(ctx, key, bytes.NewReader([]byte("payload"))); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}
	if err := meter.Put(ctx, "datasets/ds/segments/s1/manifest.json", bytes.NewReader([]byte(`{"ok":true}`))); err != nil {
		t.Fatalf("Put(manifest): %v", err)
	}
	if err := meter.CompareAndSwap(ctx, "datasets/ds/latest", "", "s1"); err != nil {
		t.Fatalf("CompareAndSwap: %v", err)
	}

	stats := meter.Measure(func() {
		keys, err := meter.List(ctx, "datasets/ds/")
		if err != nil || len(keys) != 9 {
			t.Fatalf("List = %d keys, %v; want 9 keys", len(keys), err)
		}
		rc, err := meter.Get(ctx, "datasets/ds/segments/s1/manifest.json")
		if err != nil {
			t.Fatalf("Get(manifest): %v", err)
		}
		_, err = io.ReadAll(rc)
		errs.DiscardClose(rc)
		if err != nil {
			t.Fatalf("ReadAll(manifest): %v", err)
		}

		drc, err := meter.Get(ctx, "datasets/ds/partitions/p=0/segments/s1/data/data")
		if err != nil {
			t.Fatalf("Get(data): %v", err)
		}
		_, err = io.ReadAll(drc)
		errs.DiscardClose(drc)
		if err != nil {
			t.Fatalf("ReadAll(data): %v", err)
		}
	})

	if stats.Lists != 1 || stats.ListedKeys != 9 || stats.ListPages != 3 {
		t.Errorf("List stats = (%d lists, %d keys, %d pages), want (1, 9, 3)", stats.Lists, stats.ListedKeys, stats.ListPages)
	}
	if stats.Gets != 2 || stats.MetadataGets != 1 || stats.DataGets != 1 {
		t.Errorf("Get stats = (%d gets, %d meta, %d data), want (2, 1, 1)", stats.Gets, stats.MetadataGets, stats.DataGets)
	}
	assertBytesAndRequests(t, stats, 11, 7, 5, "3 list pages + 2 gets")
}

func TestRequestMeter_MaxPageSizeCountsOnePage(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	meter := testutil.NewRequestMeter(lode.NewMemory())
	meter.SetPageSize(math.MaxInt)
	for i := range 2 {
		if err := meter.Put(ctx, "k/"+strconv.Itoa(i), bytes.NewReader([]byte("x"))); err != nil {
			t.Fatalf("Put(%d): %v", i, err)
		}
	}

	stats := meter.Measure(func() {
		if _, err := meter.List(ctx, "k/"); err != nil {
			t.Fatalf("List: %v", err)
		}
		if _, err := meter.ListPrefixes(ctx, ""); err != nil {
			t.Fatalf("ListPrefixes: %v", err)
		}
	})
	if stats.ListPages != 1 || stats.PrefixPages != 1 || stats.TotalRequests() != 2 {
		t.Errorf("stats = (%d list pages, %d prefix pages, %d requests), want (1, 1, 2)",
			stats.ListPages, stats.PrefixPages, stats.TotalRequests())
	}
}

// assertBytesAndRequests checks the metadata and data byte counts, their
// total, and the total request count that stats records.
func assertBytesAndRequests(t *testing.T, stats testutil.RequestStats, meta, data, requests int64, requestParts string) {
	t.Helper()
	if stats.MetadataBytes != meta || stats.DataBytes != data || stats.GetBytes != meta+data {
		t.Errorf("Byte stats = (%d meta, %d data, %d total), want (%d, %d, %d)",
			stats.MetadataBytes, stats.DataBytes, stats.GetBytes, meta, data, meta+data)
	}
	if stats.TotalRequests() != requests {
		t.Errorf("TotalRequests = %d, want %d (%s)", stats.TotalRequests(), requests, requestParts)
	}
}

func TestRequestMeter_PeakInFlight(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	if err := mem.Put(ctx, "datasets/ds/segments/s1/manifest.json", bytes.NewReader([]byte("{}"))); err != nil {
		t.Fatal(err)
	}

	meter := testutil.NewRequestMeter(mem)
	const workers = 4
	var arrived sync.WaitGroup
	arrived.Add(workers)
	release := make(chan struct{})

	meter.SetOnCall(func(op, _ string) {
		if op == "Get" {
			arrived.Done()
			<-release
		}
	})

	assert.NoGoRoutineLeak(t, func() {
		var done sync.WaitGroup
		for range workers {
			done.Go(func() {
				rc, err := meter.Get(ctx, "datasets/ds/segments/s1/manifest.json")
				if err != nil {
					t.Errorf("Get: %v", err)
					return
				}
				errs.DiscardClose(rc)
			})
		}

		arrived.Wait()
		close(release)
		done.Wait()
	})

	stats := meter.Snapshot()
	if stats.PeakInFlight != workers || stats.PeakGetFlight != workers {
		t.Errorf("PeakInFlight = %d, PeakGetFlight = %d; want %d", stats.PeakInFlight, stats.PeakGetFlight, workers)
	}
}

var _ lode.PrefixLister = (*testutil.RequestMeter)(nil)

func TestRequestMeter_PreservesPrefixLister(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	meter := testutil.NewRequestMeter(lode.NewMemory())
	root := lode.Open(lode.Use[lode.Store](meter))
	ds, err := root.Records(ctx, "events", lode.JSONL[lode.D]())
	if err != nil {
		t.Fatalf("Records: %v", err)
	}
	if _, err := ds.Write(ctx, lode.R(lode.D{"n": 1}), lode.D{}); err != nil {
		t.Fatalf("Write: %v", err)
	}

	stats := meter.Measure(func() {
		ids, err := root.ListDatasets(ctx, lode.DatasetListOptions{})
		if err != nil || len(ids) != 1 || ids[0] != "events" {
			t.Fatalf("ListDatasets = %v, %v; want [events]", ids, err)
		}
	})
	if stats.PrefixLists != 1 || stats.PrefixPages != 1 || stats.Lists != 0 {
		t.Errorf("ListDatasets stats = (%d prefix lists, %d prefix pages, %d lists), want (1, 1, 0)",
			stats.PrefixLists, stats.PrefixPages, stats.Lists)
	}
}

func TestRequestMeter_PanicsWithoutPrefixLister(t *testing.T) {
	t.Parallel()
	inner := struct {
		testutil.Store
		lode.ConditionalWriter
	}{lode.NewMemory(), lode.NewMemory()}
	assert.Panics(t, func() { testutil.NewRequestMeter(inner) })
}

// onePerRead returns at most one byte per Read, so a caller reading it sees
// the bytes arrive while the Put is still in progress.
type onePerRead struct{ r io.Reader }

func (o onePerRead) Read(p []byte) (int, error) {
	if len(p) > 1 {
		p = p[:1]
	}
	return o.r.Read(p)
}

func TestRequestMeter_StreamsPut(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	meter := testutil.NewRequestMeter(lode.NewMemory())
	stats := meter.Measure(func() {
		if err := meter.Put(ctx, "datasets/ds/data", onePerRead{bytes.NewReader([]byte("payload"))}); err != nil {
			t.Fatalf("Put: %v", err)
		}
	})
	if stats.Puts != 1 || stats.PutBytes != 7 {
		t.Errorf("Put stats = (%d puts, %d bytes), want (1, 7)", stats.Puts, stats.PutBytes)
	}
}

func TestRequestMeter_GetInFlightUntilClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	if err := mem.Put(ctx, "datasets/ds/data", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatal(err)
	}
	meter := testutil.NewRequestMeter(mem)

	stats := meter.Measure(func() {
		first, err := meter.Get(ctx, "datasets/ds/data")
		if err != nil {
			t.Fatalf("Get(first): %v", err)
		}
		second, err := meter.Get(ctx, "datasets/ds/data")
		if err != nil {
			t.Fatalf("Get(second): %v", err)
		}
		errs.DiscardClose(first)
		errs.DiscardClose(first) // A second Close must not end another Get.
		third, err := meter.Get(ctx, "datasets/ds/data")
		if err != nil {
			t.Fatalf("Get(third): %v", err)
		}
		errs.DiscardClose(second)
		errs.DiscardClose(third)
	})
	if stats.PeakGetFlight != 2 || stats.PeakInFlight != 2 {
		t.Errorf("PeakGetFlight = %d, PeakInFlight = %d; want 2 for two open bodies", stats.PeakGetFlight, stats.PeakInFlight)
	}

	after := meter.Measure(func() {
		rc, err := meter.Get(ctx, "datasets/ds/data")
		if err != nil {
			t.Fatalf("Get(after): %v", err)
		}
		errs.DiscardClose(rc)
	})
	if after.PeakGetFlight != 1 {
		t.Errorf("PeakGetFlight after every body closed = %d, want 1", after.PeakGetFlight)
	}
}

// blockingCloseStore serves Get bodies whose Close waits for release.
type blockingCloseStore struct {
	lode.RangeStore
	lode.PrefixLister
	closing chan struct{}
	release chan struct{}
}

func (s blockingCloseStore) Get(ctx context.Context, path string) (io.ReadCloser, error) {
	rc, err := s.RangeStore.Get(ctx, path)
	if err != nil {
		return nil, err
	}
	return blockingCloser{ReadCloser: rc, closing: s.closing, release: s.release}, nil
}

type blockingCloser struct {
	io.ReadCloser
	closing chan struct{}
	release chan struct{}
}

func (b blockingCloser) Close() error {
	close(b.closing)
	<-b.release
	return b.ReadCloser.Close()
}

func TestRequestMeter_GetInFlightUntilCloseReturns(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	if err := mem.Put(ctx, "datasets/ds/data", bytes.NewReader([]byte("x"))); err != nil {
		t.Fatal(err)
	}
	pl, ok := mem.(lode.PrefixLister)
	if !ok {
		t.Fatal("Memory does not implement PrefixLister")
	}
	inner := blockingCloseStore{RangeStore: mem, PrefixLister: pl, closing: make(chan struct{}), release: make(chan struct{})}
	meter := testutil.NewRequestMeter(inner)

	rc, err := meter.Get(ctx, "datasets/ds/data")
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	var stats testutil.RequestStats
	assert.NoGoRoutineLeak(t, func() {
		var closing sync.WaitGroup
		closing.Go(func() {
			if err := rc.Close(); err != nil {
				t.Errorf("Close: %v", err)
			}
		})
		<-inner.closing

		// The first body is still closing, so a second Get overlaps it.
		stats = meter.Measure(func() {
			if _, err := meter.Exists(ctx, "datasets/ds/data"); err != nil {
				t.Errorf("Exists: %v", err)
			}
		})
		close(inner.release)
		closing.Wait()
	})
	if stats.PeakInFlight != 2 {
		t.Errorf("PeakInFlight during a blocking Close = %d, want 2", stats.PeakInFlight)
	}
}

func TestRequestMeter_ReaderAtPreservesCloser(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fs, err := lode.NewFS(t.TempDir())
	if err != nil {
		t.Fatalf("NewFS: %v", err)
	}
	if err := fs.Put(ctx, "datasets/ds/data/part", bytes.NewReader([]byte("payload"))); err != nil {
		t.Fatal(err)
	}
	raw, err := fs.ReaderAt(ctx, "datasets/ds/data/part")
	if err != nil {
		t.Fatalf("FS.ReaderAt: %v", err)
	}
	if c, ok := raw.(io.Closer); !ok {
		t.Fatal("FS.ReaderAt does not return an io.Closer; the test premise no longer holds")
	} else if err := c.Close(); err != nil {
		t.Fatal(err)
	}

	meter := testutil.NewRequestMeter(fs)
	ra, err := meter.ReaderAt(ctx, "datasets/ds/data/part")
	if err != nil {
		t.Fatalf("ReaderAt: %v", err)
	}
	c, ok := ra.(io.Closer)
	if !ok {
		t.Fatal("metered FS ReaderAt hides io.Closer")
	}
	buf := make([]byte, 3)
	if _, err := ra.ReadAt(buf, 0); err != nil {
		t.Fatalf("ReadAt: %v", err)
	}
	if err := c.Close(); err != nil {
		t.Errorf("Close: %v", err)
	}
	if _, err := ra.ReadAt(buf, 0); err == nil {
		t.Error("ReadAt after Close succeeded; Close did not reach the inner file")
	}

	mem := lode.NewMemory()
	if err := mem.Put(ctx, "datasets/ds/data/part", bytes.NewReader([]byte("payload"))); err != nil {
		t.Fatal(err)
	}
	memRA, err := testutil.NewRequestMeter(mem).ReaderAt(ctx, "datasets/ds/data/part")
	if err != nil {
		t.Fatalf("Memory ReaderAt: %v", err)
	}
	if _, ok := memRA.(io.Closer); ok {
		t.Error("metered Memory ReaderAt implements io.Closer, but its inner reader does not")
	}
}

func TestRequestMeter_RangeReadsCountRequestsAndBytes(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	mem := lode.NewMemory()
	if err := mem.Put(ctx, "datasets/ds/segments/s1/manifest.json", bytes.NewReader([]byte(`{"ok":true}`))); err != nil {
		t.Fatal(err)
	}
	if err := mem.Put(ctx, "datasets/ds/data/part", bytes.NewReader([]byte("payload"))); err != nil {
		t.Fatal(err)
	}
	meter := testutil.NewRequestMeter(mem)

	stats := meter.Measure(func() {
		if _, err := meter.ReadRange(ctx, "datasets/ds/segments/s1/manifest.json", 0, 4); err != nil {
			t.Fatalf("ReadRange(manifest): %v", err)
		}
		if _, err := meter.ReadRange(ctx, "datasets/ds/data/part", 0, 3); err != nil {
			t.Fatalf("ReadRange(data): %v", err)
		}
		ra, err := meter.ReaderAt(ctx, "datasets/ds/data/part")
		if err != nil {
			t.Fatalf("ReaderAt: %v", err)
		}
		buf := make([]byte, 2)
		for _, off := range []int64{0, 2, 4} {
			if _, err := ra.ReadAt(buf, off); err != nil {
				t.Fatalf("ReadAt(%d): %v", off, err)
			}
		}
	})
	if stats.ReadRanges != 2 || stats.ReaderAts != 1 || stats.ReadAts != 3 {
		t.Errorf("range stats = (%d ranges, %d readerats, %d readats), want (2, 1, 3)",
			stats.ReadRanges, stats.ReaderAts, stats.ReadAts)
	}
	assertBytesAndRequests(t, stats, 4, 9, 6, "2 ranges + 1 open + 3 reads")
}
