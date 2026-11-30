package lode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-openapi/testify/v2/assert"

	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/testutil"
)

func TestManifestValidation_StrictAllowlists(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		hive   bool
		mutate func(*Manifest)
		wantOk bool
	}{
		{
			name:   "unknown schema_name",
			mutate: func(m *Manifest) { m.SchemaName = "foreign-manifest" },
		},
		{
			name:   "unknown future format_version",
			mutate: func(m *Manifest) { m.FormatVersion = "1.4.0" },
		},
		{
			name:   "unknown major format_version",
			mutate: func(m *Manifest) { m.FormatVersion = "2.0.0" },
		},
		{
			name:   "unknown partitioner",
			mutate: func(m *Manifest) { m.Partitioner = "hive-indexed" },
		},
		{
			name: "protocol set on 1.2.0",
			mutate: func(m *Manifest) {
				m.FormatVersion = "1.2.0"
				m.PublicationProtocol = PublicationProtocolCanonical
				m.PartitionIndex = ""
			},
		},
		{
			name: "partition_index set on 1.2.0",
			hive: true,
			mutate: func(m *Manifest) {
				m.FormatVersion = "1.2.0"
				m.PublicationProtocol = ""
				m.PartitionIndex = PartitionIndexComplete
			},
		},
		{
			name:   "1.3.0 unpartitioned missing protocol",
			mutate: func(m *Manifest) { m.PublicationProtocol = "" },
		},
		{
			name:   "1.3.0 unpartitioned wrong protocol",
			mutate: func(m *Manifest) { m.PublicationProtocol = PublicationProtocolIndexFirst },
		},
		{
			name:   "1.3.0 unpartitioned partition_index rejected",
			mutate: func(m *Manifest) { m.PartitionIndex = PartitionIndexComplete },
		},
		{
			name:   "1.3.0 unpartitioned canonical protocol valid",
			mutate: func(*Manifest) {},
			wantOk: true,
		},
		{
			name:   "1.3.0 hive missing protocol",
			hive:   true,
			mutate: func(m *Manifest) { m.PublicationProtocol = "" },
		},
		{
			name: "1.3.0 hive wrong protocol",
			hive: true,
			mutate: func(m *Manifest) {
				m.PublicationProtocol = PublicationProtocolCanonical
			},
		},
		{
			name: "1.3.0 hive unknown partition_index rejected",
			hive: true,
			mutate: func(m *Manifest) {
				m.PartitionIndex = "partial"
			},
		},
		{
			name:   "1.3.0 hive index-first protocol valid",
			hive:   true,
			mutate: func(*Manifest) {},
			wantOk: true,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := NewMemory()
			var opts []DatasetOption
			canonicalDir := "snapshots"
			if tc.hive {
				opts = append(opts, hive("day"))
				canonicalDir = "segments"
			}
			snap, err := tryWrite(t, store, jsonl, R(D{"day": "d1"}), opts...)
			if err != nil {
				t.Fatal(err)
			}
			p := fmt.Sprintf("datasets/events/%s/%s/manifest.json", canonicalDir, snap.ID)
			m := readManifest(t, store, p)
			tc.mutate(m)
			writeManifestAt(t, store, p, m)

			_, viewErr := OpenReadOnly(Use(store)).Records(t.Context(), "events", jsonl)
			if tc.wantOk {
				if viewErr != nil {
					t.Fatalf("OpenReadOnly = %v, want nil", viewErr)
				}
				return
			}
			if !errors.Is(viewErr, ErrManifestInvalid) {
				t.Fatalf("OpenReadOnly = %v, want ErrManifestInvalid", viewErr)
			}
		})
	}
}

func TestWriter_RevalidatesHeadProtocolOnAdvance(t *testing.T) {
	t.Parallel()
	store := NewMemory()
	staleWriter := openOn(t, store, jsonl)
	first, err := staleWriter.Write(t.Context(), R(D{"a": 1}), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate another process advancing latest to a head with incompatible
	// settings after staleWriter already verified first.ID.
	second, err := tryWrite(t, store, jsonl, R(D{"a": 2}))
	if err != nil {
		t.Fatal(err)
	}
	p := "datasets/events/snapshots/" + string(second.ID) + "/manifest.json"
	m := readManifest(t, store, p)
	m.Compressor = "gzip"
	writeManifestAt(t, store, p, m)

	if _, err := staleWriter.Write(t.Context(), R(D{"a": 3}), nil); !errors.Is(err, ErrSettingsMismatch) || !strings.Contains(err.Error(), "compressor mismatch") {
		t.Fatalf("stale Write = %v, want compressor ErrSettingsMismatch", err)
	}
	if _, err := staleWriter.Expire(t.Context(), ExpireRequest{IDs: []SnapshotID{first.ID}}); !errors.Is(err, ErrSettingsMismatch) {
		t.Fatalf("stale Expire = %v, want ErrSettingsMismatch", err)
	}
	if _, err := staleWriter.Sweep(t.Context(), SweepRequest{Grace: time.Minute}); !errors.Is(err, ErrSettingsMismatch) {
		t.Fatalf("stale Sweep = %v, want ErrSettingsMismatch", err)
	}

	// Verify publication protocol mismatch classification directly.
	mine := staleWriter.settings()
	other := mine
	other.protocol = PublicationProtocolIndexFirst
	if mErr := mine.mismatch(other); !errors.Is(mErr, ErrSettingsMismatch) || !strings.Contains(mErr.Error(), "publication protocol mismatch") {
		t.Fatalf("protocol mismatch = %v, want publication protocol ErrSettingsMismatch", mErr)
	}
}

type stagedObserverStore struct {
	Store
	mu       sync.Mutex
	staged   map[string]SnapshotID
	deletes  []string
	failPath string
}

func (s *stagedObserverStore) Put(ctx context.Context, p string, r io.Reader) error {
	data, err := io.ReadAll(r)
	if err != nil {
		return err
	}
	if strings.Contains(p, "/staged/") {
		var m Manifest
		if decErr := json.Unmarshal(data, &m); decErr == nil {
			s.mu.Lock()
			if s.staged == nil {
				s.staged = make(map[string]SnapshotID)
			}
			s.staged[p] = m.ParentSnapshotID
			s.mu.Unlock()
		}
	}
	if s.failPath != "" && strings.HasSuffix(p, s.failPath) {
		return errors.New("injected: canonical manifest Put lost")
	}
	return s.Store.Put(ctx, p, strings.NewReader(string(data)))
}

func (s *stagedObserverStore) Delete(ctx context.Context, p string) error {
	if strings.Contains(p, "/staged/") {
		s.mu.Lock()
		s.deletes = append(s.deletes, p)
		s.mu.Unlock()
	}
	return s.Store.Delete(ctx, p)
}

func TestWrite_StagedRetriesPreserveImmutability(t *testing.T) {
	t.Parallel()

	t.Run("reparented retry writes distinct attempt keys and cleans descending", func(t *testing.T) {
		base := NewMemory()
		first, err := tryWrite(t, base, jsonl, R(D{"a": 1}))
		if err != nil {
			t.Fatal(err)
		}
		obs := &stagedObserverStore{Store: base}
		racer := &beforePointerCAS{Store: obs}
		loser := openOn(t, racer, jsonl, WithRetry(2), WithRetryBaseDelay(time.Millisecond))
		var winner *Snapshot
		racer.hook = func() {
			var wErr error
			winner, wErr = tryWrite(t, base, jsonl, R(D{"a": 2}))
			if wErr != nil {
				t.Error(wErr)
			}
		}

		committed, err := loser.Write(t.Context(), R(D{"a": 3}), nil)
		if err != nil {
			t.Fatalf("loser.Write = %v", err)
		}
		a0 := "datasets/events/staged/" + string(committed.ID) + "/000000.json"
		a1 := "datasets/events/staged/" + string(committed.ID) + "/000001.json"
		if obs.staged[a0] != first.ID || obs.staged[a1] != winner.ID {
			t.Fatalf("staged parents = %v, want %s->%s and %s->%s", obs.staged, a0, first.ID, a1, winner.ID)
		}
		if !slices.Equal(obs.deletes, []string{a1, a0}) {
			t.Fatalf("staged deletes = %v, want descending [%s %s]", obs.deletes, a1, a0)
		}
		if exists(t, base, a0) || exists(t, base, a1) {
			t.Fatal("staged attempt keys remain after publication")
		}
	})

	t.Run("uncertain retry preserves attempts and resolves highest without listing", func(t *testing.T) {
		base := NewMemory()
		if _, err := tryWrite(t, base, jsonl, R(D{"a": 1})); err != nil {
			t.Fatal(err)
		}
		obs := &stagedObserverStore{Store: base, failPath: "/manifest.json"}
		racer := &beforePointerCAS{Store: obs}
		loser := openOn(t, racer, jsonl, WithRetry(2), WithRetryBaseDelay(time.Millisecond))
		var winner *Snapshot
		racer.hook = func() {
			var wErr error
			winner, wErr = tryWrite(t, base, jsonl, R(D{"a": 2}))
			if wErr != nil {
				t.Error(wErr)
			}
		}

		_, err := loser.Write(t.Context(), R(D{"a": 3}), nil)
		if !errors.Is(err, history.ErrManifestUncertain) {
			t.Fatalf("loser.Write = %v, want ErrManifestUncertain", err)
		}

		// With List forbidden, both OpenReadOnly and a subsequent writer resolve
		// the highest attempt (000001.json -> parent winner.ID).
		noList := unlisted{base}
		view, err := OpenReadOnly(Use(noList)).Records(t.Context(), "events", jsonl)
		if err != nil {
			t.Fatalf("OpenReadOnly(unlisted) = %v", err)
		}
		head, err := view.Latest(t.Context())
		if err != nil || head.ID != winner.ID {
			t.Fatalf("view.Latest = %v, %v; want committed parent %s", head, err, winner.ID)
		}

		next, err := tryWrite(t, noList, jsonl, R(D{"a": 4}))
		if err != nil {
			t.Fatalf("recovery Write(unlisted) = %v", err)
		}
		recovered, err := view.Snapshot(t.Context(), next.ParentSnapshotID)
		if err != nil || recovered.ParentSnapshotID != winner.ID {
			t.Fatalf("recovered parent = %+v, %v; want ParentSnapshotID=%s", recovered, err, winner.ID)
		}
	})
}

func TestPendingHead_BoundedZeroListResolution(t *testing.T) {
	t.Parallel()
	store := NewMemory()
	first, err := tryWrite(t, store, jsonl, R(D{"a": 1}))
	if err != nil {
		t.Fatal(err)
	}
	faulty := testutil.NewFaultStore(store)
	faulty.SetPutError(errors.New("injected: manifest lost"), "/manifest.json")
	if _, err := tryWrite(t, faulty, jsonl, R(D{"a": 2})); err == nil {
		t.Fatal("expected pending commit failure")
	}

	noList := unlisted{store}
	view, err := OpenReadOnly(Use(noList)).Records(t.Context(), "events", jsonl)
	if err != nil {
		t.Fatalf("OpenReadOnly(unlisted) = %v", err)
	}
	got, err := view.Latest(t.Context())
	if err != nil || got.ID != first.ID {
		t.Fatalf("view.Latest(unlisted) = %v, %v; want %s", got, err, first.ID)
	}

	ds := openOn(t, noList, jsonl)
	wLatest, err := ds.Latest(t.Context())
	if err != nil || wLatest.ID != first.ID {
		t.Fatalf("writer.Latest(unlisted) = %v, %v; want %s", wLatest, err, first.ID)
	}

	// Pending first commit alone does not establish dataset existence for views.
	pendingOnly := NewMemory()
	faultyFirst := testutil.NewFaultStore(pendingOnly)
	faultyFirst.SetPutError(errors.New("injected: first manifest lost"), "/manifest.json")
	if _, err := tryWrite(t, faultyFirst, jsonl, R(D{"a": 1})); err == nil {
		t.Fatal("expected first commit failure")
	}
	if _, err := OpenReadOnly(Use(pendingOnly)).Records(t.Context(), "events", jsonl); !errors.Is(err, ErrNotFound) {
		t.Fatalf("OpenReadOnly(pending first only) = %v, want ErrNotFound", err)
	}
	emptyWriter := openOn(t, unlisted{pendingOnly}, jsonl)
	if _, err := emptyWriter.Latest(t.Context()); !errors.Is(err, ErrNoSnapshots) {
		t.Fatalf("Latest(pending first only, unlisted) = %v, want ErrNoSnapshots", err)
	}
}

func TestManifests_EmptyPartitionSemantics(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := NewMemory()
	layout := Hive("day", "run_id")
	ds := openOn(t, store, jsonl, WithLayout(layout))

	mustPart := func(s string) PartitionPath {
		t.Helper()
		p, err := ParsePartitionPath(s)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	collect := func(seq func(func(LoadedManifest, error) bool)) ([]LoadedManifest, error) {
		var out []LoadedManifest
		for m, err := range seq {
			if err != nil {
				return out, err
			}
			out = append(out, m)
		}
		return out, nil
	}

	// 1. Nonexistent dataset -> ErrNotFound on filtered Manifests.
	if _, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-28/run_id=r1"), ManifestListOptions{})); !errors.Is(err, ErrNotFound) {
		t.Fatalf("empty dataset Manifests(partition) = %v, want ErrNotFound", err)
	}

	// 2. Pending first commit only -> ErrNotFound on filtered Manifests.
	faulty := testutil.NewFaultStore(store)
	faulty.SetPutError(errors.New("injected: first manifest lost"), "/manifest.json")
	if _, err := tryWrite(t, faulty, jsonl, R(D{"day": "2026-11-28", "run_id": "r0"}), WithLayout(layout)); err == nil {
		t.Fatal("expected pending first commit failure")
	}
	if _, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-28/run_id=missing"), ManifestListOptions{})); !errors.Is(err, ErrNotFound) {
		t.Fatalf("pending-first-only dataset Manifests(partition) = %v, want ErrNotFound", err)
	}

	// 3. Complete history and commit one snapshot in day=2026-11-28/run_id=r1.
	committed, err := tryWrite(t, store, jsonl, R(D{"day": "2026-11-28", "run_id": "r1"}), WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	// Existing dataset + empty leaf partition -> 0 items, nil error.
	got, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-28/run_id=missing"), ManifestListOptions{}))
	if err != nil || len(got) != 0 {
		t.Fatalf("empty leaf partition = %v, %v; want 0 items, nil", got, err)
	}

	// Existing dataset + partial-segment subtree match -> yields both completed r0 and r1.
	subtree, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-28"), ManifestListOptions{}))
	if err != nil || len(subtree) != 2 || subtree[1].Ref.ID != committed.ID {
		t.Fatalf("matching subtree = %v, %v; want [r0 %s], nil", subtree, err, committed.ID)
	}

	// Existing dataset + unmatched subtree -> 0 items, nil error.
	emptySubtree, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-29"), ManifestListOptions{}))
	if err != nil || len(emptySubtree) != 0 {
		t.Fatalf("empty subtree = %v, %v; want 0 items, nil", emptySubtree, err)
	}

	// Unpartitioned dataset + non-empty partition -> ErrNotPartitioned.
	plain := recordsWith(t, store, "plain", jsonl)
	if _, err := plain.Write(ctx, R(D{"x": 1}), nil); err != nil {
		t.Fatal(err)
	}
	if _, err := collect(plain.Manifests(ctx, mustPart("day=2026-11-28"), ManifestListOptions{})); !errors.Is(err, ErrNotPartitioned) {
		t.Fatalf("unpartitioned Manifests(partition) = %v, want ErrNotPartitioned", err)
	}

	// Removed dataset -> ErrRemoved.
	if err := Open(Use(store)).RemoveDataset(ctx, "events"); err != nil {
		t.Fatal(err)
	}
	if _, err := collect(ds.Manifests(ctx, mustPart("day=2026-11-28/run_id=missing"), ManifestListOptions{})); !errors.Is(err, ErrRemoved) {
		t.Fatalf("removed dataset Manifests(partition) = %v, want ErrRemoved", err)
	}
}

type peakGetMeter struct {
	Store
	inFlight atomic.Int64
	peak     atomic.Int64
}

func (m *peakGetMeter) Get(ctx context.Context, p string) (io.ReadCloser, error) {
	if !strings.HasSuffix(p, "/manifest.json") {
		return m.Store.Get(ctx, p)
	}
	cur := m.inFlight.Add(1)
	for {
		prev := m.peak.Load()
		if cur <= prev || m.peak.CompareAndSwap(prev, cur) {
			break
		}
	}
	time.Sleep(2 * time.Millisecond)
	defer m.inFlight.Add(-1)
	return m.Store.Get(ctx, p)
}

func TestRoot_WithMaxConcurrency(t *testing.T) {
	testutil.Serial(t, "spawns concurrent prefetch goroutines")

	for _, bad := range []int{0, -1, -100} {
		if _, err := Open(Memory(), WithMaxConcurrency(bad)).Records(t.Context(), "events", jsonl); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("Open(WithMaxConcurrency(%d)) = %v, want ErrInvalidArgument", bad, err)
		}
		if _, err := OpenReadOnly(Memory(), WithMaxConcurrency(bad)).Records(t.Context(), "events", jsonl); !errors.Is(err, ErrInvalidArgument) {
			t.Fatalf("OpenReadOnly(WithMaxConcurrency(%d)) = %v, want ErrInvalidArgument", bad, err)
		}
	}

	base := NewMemory()
	writer := openOn(t, base, jsonl)
	for i := range 20 {
		if _, err := writer.Write(t.Context(), R(D{"i": i}), nil); err != nil {
			t.Fatal(err)
		}
	}

	const capLimit = 3
	meter := &peakGetMeter{Store: base}
	readRoot := OpenReadOnly(Use(meter), WithMaxConcurrency(capLimit))
	view, err := readRoot.Records(t.Context(), "events", jsonl)
	if err != nil {
		t.Fatal(err)
	}
	meter.peak.Store(0)

	assert.NoGoRoutineLeak(t, func() {
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				for _, mErr := range view.Manifests(t.Context(), PartitionPath{}, ManifestListOptions{Prefetch: 16}) {
					if mErr != nil {
						t.Error(mErr)
						return
					}
				}
			})
		}
		wg.Wait()
	})

	if got := meter.peak.Load(); got > capLimit {
		t.Fatalf("peak concurrent Gets = %d, want <= %d", got, capLimit)
	}
}

func TestStagedPendingCommit_SweepKeepsDataAndMissingDataFailsCompletion(t *testing.T) {
	t.Parallel()

	t.Run("sweep past grace holds recoverable staged head data for completion", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl)
		first, err := ds.Write(t.Context(), R(D{"seq": 1}), nil)
		if err != nil {
			t.Fatal(err)
		}

		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: canonical manifest lost"), "/manifest.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"seq": 2})); err == nil {
			t.Fatal("expected canonical manifest write failure")
		}
		pendingID := SnapshotID(strings.TrimSpace(readObject(t, store, "datasets/events/latest")))
		if pendingID == first.ID {
			t.Fatal("expected latest pointer to advance to pending commit")
		}

		sweeper := openOn(t, store, jsonl)
		rep, err := sweeper.Sweep(t.Context(), SweepRequest{Grace: time.Nanosecond})
		if err != nil {
			t.Fatalf("Sweep: %v", err)
		}
		if rep.Orphans != 0 || rep.Objects != 0 {
			t.Fatalf("Sweep report = %+v, want 0 objects reclaimed from recoverable staged head", rep)
		}

		recoveredWriter := openOn(t, store, jsonl)
		third, err := recoveredWriter.Write(t.Context(), R(D{"seq": 3}), nil)
		if err != nil {
			t.Fatalf("Write after Sweep: %v", err)
		}
		if third.ParentSnapshotID != pendingID {
			t.Fatalf("third parent = %s, want %s", third.ParentSnapshotID, pendingID)
		}
		rows, err := recoveredWriter.Read(t.Context(), pendingID)
		if err != nil || len(rows) != 1 || rows[0]["seq"] != float64(2) {
			t.Fatalf("Read(pendingID) = %v, %v; want seq=2", rows, err)
		}
	})

	t.Run("completion refuses staged parent whose data object is missing", func(t *testing.T) {
		store := NewMemory()
		ds := openOn(t, store, jsonl)
		if _, err := ds.Write(t.Context(), R(D{"seq": 1}), nil); err != nil {
			t.Fatal(err)
		}

		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("injected: canonical manifest lost"), "/manifest.json")
		if _, err := tryWrite(t, faulty, jsonl, R(D{"seq": 2})); err == nil {
			t.Fatal("expected canonical manifest write failure")
		}
		pendingID := SnapshotID(strings.TrimSpace(readObject(t, store, "datasets/events/latest")))
		keys, err := store.List(t.Context(), "datasets/events/snapshots/"+string(pendingID)+"/data/")
		if err != nil || len(keys) == 0 {
			t.Fatalf("List pending data = %v, %v", keys, err)
		}
		for _, k := range keys {
			if err := store.Delete(t.Context(), k); err != nil {
				t.Fatal(err)
			}
		}

		fresh := openOn(t, store, jsonl)
		if _, err := fresh.Write(t.Context(), R(D{"seq": 3}), nil); !errors.Is(err, ErrHeadUncommitted) {
			t.Fatalf("Write over missing pending data = %v, want ErrHeadUncommitted", err)
		}
	})
}

func TestWrite_PropagatesReadErrorOnConcurrentManifestCompletion(t *testing.T) {
	t.Parallel()
	mem := NewMemory()
	faulty := testutil.NewFaultStore(mem)
	readFault := errors.New("injected: transient Get fault")
	completed := false
	faulty.SetBeforePut(func(p string) {
		if !completed && strings.HasSuffix(p, "/manifest.json") {
			completed = true
			if _, wErr := tryWrite(t, mem, jsonl, R(D{"seq": 2})); wErr != nil {
				t.Errorf("concurrent completer Write = %v", wErr)
			}
			faulty.SetGetError(readFault, p)
		}
	})

	_, err := tryWrite(t, faulty, jsonl, R(D{"seq": 1}))
	if !errors.Is(err, readFault) || errors.Is(err, ErrPathExists) {
		t.Fatalf("Write after concurrent completion + Get fault = %v, want %v without ErrPathExists", err, readFault)
	}
}
