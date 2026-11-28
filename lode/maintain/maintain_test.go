package maintain_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
	"github.com/pithecene/lode/lode/maintain"
)

func TestMigrateIndexFirst_MixedLegacyHiveDatasetAndEquivalence(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := lode.NewMemory()
	layout := lode.Hive("day", "run_id")
	ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	s1, err := ds.Write(ctx, lode.R(lode.D{"day": "2026-11-26", "run_id": "r1", "v": 1}), nil)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := ds.Write(ctx, lode.R(
		lode.D{"day": "2026-11-27", "run_id": "r2", "v": 2},
		lode.D{"day": "2026-11-27", "run_id": "r3", "v": 3},
	), nil)
	if err != nil {
		t.Fatal(err)
	}
	sExpired, err := ds.Write(ctx, lode.R(lode.D{"day": "2026-11-27", "run_id": "r-gone", "v": 9}), nil)
	if err != nil {
		t.Fatal(err)
	}
	s3, err := ds.Write(ctx, lode.R(lode.D{"day": "2026-11-28", "run_id": "r4", "v": 4}), nil)
	if err != nil {
		t.Fatal(err)
	}

	// Simulate:
	// - s1 as a pre-canonical 1.0.0 Hive snapshot (partition manifest.json only)
	// - s2 as a 1.2.0 canonical-only Hive snapshot (missing partition references)
	// - sExpired as an interrupted tombstone expiry (tombstone + leftover data)
	// - s3 as a 1.2.0 Hive head snapshot (partition manifest.json copy, no reference, no index-complete.json)
	makePreCanonicalFormat10(t, store, s1.ID, "day=2026-11-26/run_id=r1")
	makeLegacy12WithoutRefs(t, store, s2.ID, "day=2026-11-27/run_id=r2", "day=2026-11-27/run_id=r3")
	makeInterruptedExpiry(t, store, ds, sExpired)
	makeLegacy12WithPartCopy(t, store, s3.ID, "day=2026-11-28/run_id=r4")
	if err := store.Delete(ctx, "datasets/events/index-complete.json"); err != nil {
		t.Fatal(err)
	}

	// Verify unmigrated state via ReadRoot (RequireComplete fails with ErrIndexIncomplete).
	preView, err := lode.OpenReadOnly(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	if ok, iErr := preView.IndexComplete(ctx); iErr != nil || ok {
		t.Fatalf("pre-migration view IndexComplete(ctx) = %t, %v; want false, nil", ok, iErr)
	}
	r2Part, err := lode.ParsePartitionPath("day=2026-11-27/run_id=r2")
	if err != nil {
		t.Fatal(err)
	}
	var reqErr error
	for _, mErr := range preView.Manifests(ctx, r2Part, lode.ManifestListOptions{RequireComplete: true}) {
		if mErr != nil {
			reqErr = mErr
			break
		}
	}
	if !errors.Is(reqErr, lode.ErrIndexIncomplete) {
		t.Fatalf("pre-migration Manifests(RequireComplete) = %v, want ErrIndexIncomplete", reqErr)
	}

	// 1. Dry-run preview mutates nothing.
	dryRep, err := maintain.MigrateIndexFirst(ctx, lode.Use(store), "events", maintain.WithDryRun())
	if err != nil {
		t.Fatalf("MigrateIndexFirst(DryRun) = %v", err)
	}
	if !dryRep.DryRun || dryRep.PromotedManifests != 1 || dryRep.BackfilledReferences != 4 || !slices.Equal(dryRep.SettledSnapshots, []lode.SnapshotID{sExpired.ID}) {
		t.Fatalf("unexpected dry-run report: %+v", dryRep)
	}
	if ok, _ := store.Exists(ctx, "datasets/events/index-complete.json"); ok {
		t.Fatal("DryRun created index-complete.json")
	}

	// 2. Live migration upgrades dataset to complete index-first-v1.
	liveRep, err := maintain.MigrateIndexFirst(ctx, lode.Use(store), "events")
	if err != nil {
		t.Fatalf("MigrateIndexFirst = %v", err)
	}
	if liveRep.AlreadyMigrated || liveRep.ActivationSnapshotID == "" || liveRep.PromotedManifests != 1 || liveRep.BackfilledReferences != 4 {
		t.Fatalf("unexpected live migration report: %+v", liveRep)
	}

	// 3. Verify DatasetReport is 100% healthy and index-complete.
	audit, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events")
	if err != nil || !audit.Healthy() || !audit.IndexComplete || !audit.IndexMarkerPresent {
		t.Fatalf("post-migration VerifyDataset = %+v, %v", audit, err)
	}

	// 4. Verify selective retrieval with RequireComplete now succeeds for every historical snapshot!
	postView, err := lode.OpenReadOnly(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	if ok, iErr := postView.IndexComplete(ctx); iErr != nil || !ok {
		t.Fatalf("post-migration view IndexComplete(ctx) = %t, %v; want true, nil", ok, iErr)
	}
	for _, tc := range []struct {
		part string
		want lode.SnapshotID
	}{
		{"day=2026-11-26/run_id=r1", s1.ID},
		{"day=2026-11-27/run_id=r2", s2.ID},
		{"day=2026-11-27/run_id=r3", s2.ID},
		{"day=2026-11-28/run_id=r4", s3.ID},
	} {
		pp, pErr := lode.ParsePartitionPath(tc.part)
		if pErr != nil {
			t.Fatal(pErr)
		}
		var got []lode.SnapshotID
		for loaded, mErr := range postView.Manifests(ctx, pp, lode.ManifestListOptions{RequireComplete: true}) {
			if mErr != nil {
				t.Fatalf("Manifests(%s) = %v", tc.part, mErr)
			}
			got = append(got, loaded.Ref.ID)
		}
		if !slices.Equal(got, []lode.SnapshotID{tc.want}) {
			t.Fatalf("Manifests(%s) = %v, want [%s]", tc.part, got, tc.want)
		}
	}

	// 5. Idempotent re-run reports AlreadyMigrated.
	again, err := maintain.MigrateIndexFirst(ctx, lode.Use(store), "events")
	if err != nil || !again.AlreadyMigrated || again.ActivationSnapshotID != "" {
		t.Fatalf("second MigrateIndexFirst = %+v, %v; want AlreadyMigrated=true", again, err)
	}
}

type casHookStore struct {
	lode.Store
	beforeCAS func()
}

func (s *casHookStore) CompareAndSwap(ctx context.Context, p, expected, replacement string) error {
	if fn := s.beforeCAS; fn != nil && strings.HasSuffix(p, "/latest") {
		s.beforeCAS = nil
		fn()
	}
	return s.Store.CompareAndSwap(ctx, p, expected, replacement)
}

func seedOnlineMigrationBase(t *testing.T) (lode.RangeStore, lode.ComponentOption) {
	t.Helper()
	ctx := t.Context()
	base := lode.NewMemory()
	layout := lode.Hive("day")
	ds, err := lode.Open(lode.Use(base)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	s1, err := ds.Write(ctx, lode.R(lode.D{"day": "d1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	makeLegacy12WithoutRefs(t, base, s1.ID, "day=d1")
	if err := base.Delete(ctx, "datasets/events/index-complete.json"); err != nil {
		t.Fatal(err)
	}
	return base, lode.WithLayout(layout)
}

func TestMigrateIndexFirst_OnlineConcurrencyAndFencing(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("concurrent 1.3.0 writer during activation succeeds with retry", func(t *testing.T) {
		base, layoutOpt := seedOnlineMigrationBase(t)
		hooked := &casHookStore{Store: base}
		var concurrentSnap *lode.Snapshot
		hooked.beforeCAS = func() {
			w2, wErr := lode.Open(lode.Use(base)).Records(ctx, "events", lode.JSONL[lode.D](), layoutOpt)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			concurrentSnap, wErr = w2.Write(ctx, lode.R(lode.D{"day": "d2"}), nil)
			if wErr != nil {
				t.Error(wErr)
			}
		}

		rep, err := maintain.MigrateIndexFirst(
			ctx,
			lode.Use[lode.Store](hooked),
			"events",
			maintain.WithRetry(2),
			maintain.WithRetryBaseDelay(time.Millisecond),
			maintain.WithRetryMaxDelay(5*time.Millisecond),
			maintain.WithRetryJitter(0.5),
		)
		if err != nil {
			t.Fatalf("online MigrateIndexFirst = %v", err)
		}
		if rep.ActivationSnapshotID == "" || concurrentSnap == nil {
			t.Fatalf("unexpected online report: %+v", rep)
		}
	})

	t.Run("concurrent legacy pre-1.3.0 commit during migration fails with ErrSettingsMismatch", func(t *testing.T) {
		base, layoutOpt := seedOnlineMigrationBase(t)
		hooked := &casHookStore{Store: base}
		hooked.beforeCAS = func() {
			w2, wErr := lode.Open(lode.Use(base)).Records(ctx, "events", lode.JSONL[lode.D](), layoutOpt)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			s2, wErr := w2.Write(ctx, lode.R(lode.D{"day": "d2"}), nil)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			// Downgrade s2 to simulate an unfenced 1.2.0 writer appending mid-migration.
			makeLegacy12WithoutRefs(t, base, s2.ID, "day=d2")
		}

		_, err := maintain.MigrateIndexFirst(ctx, lode.Use[lode.Store](hooked), "events", maintain.WithRetry(2), maintain.WithRetryBaseDelay(time.Millisecond))
		if !errors.Is(err, lode.ErrSettingsMismatch) {
			t.Fatalf("MigrateIndexFirst with concurrent 1.2.0 commit = %v, want ErrSettingsMismatch", err)
		}
	})
}

func seedSingleUnpartitionedHead(t *testing.T) (lode.RangeStore, *lode.Snapshot) {
	t.Helper()
	store := lode.NewMemory()
	ds, err := lode.Open(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D]())
	if err != nil {
		t.Fatal(err)
	}
	snap, err := ds.Write(t.Context(), lode.R(lode.D{"n": 1}), nil)
	if err != nil {
		t.Fatal(err)
	}
	return store, snap
}

func TestRecoverHead_AllRecoveryActions(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("committed head returns RecoveryNone", func(t *testing.T) {
		store, snap := seedSingleUnpartitionedHead(t)
		rep, err := maintain.RecoverHead(ctx, lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryNone || rep.HeadID != snap.ID {
			t.Fatalf("RecoverHead(committed) = %+v, %v", rep, err)
		}
	})

	t.Run("staged pending commit completes canonical manifest", func(t *testing.T) {
		store := lode.NewMemory()
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("manifest lost"), "/manifest.json")
		ds, err := lode.Open(lode.Use(faulty)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ds.Write(ctx, lode.R(lode.D{"day": "d1", "n": 42}), nil); err == nil {
			t.Fatal("expected pending commit error")
		}

		rep, err := maintain.RecoverHead(ctx, lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryCompletedStaged || rep.HeadID == "" {
			t.Fatalf("RecoverHead(staged) = %+v, %v", rep, err)
		}
		view, err := lode.OpenReadOnly(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D]())
		if err != nil {
			t.Fatalf("OpenReadOnly after RecoverHead = %v", err)
		}
		rows, err := view.Read(ctx, rep.HeadID)
		if err != nil || len(rows) != 1 || rows[0]["day"] != "d1" {
			t.Fatalf("Read(recovered) = %v, %v", rows, err)
		}
	})

	t.Run("pointerless dataset creates latest pointer", func(t *testing.T) {
		store := lode.NewMemory()
		ds, err := lode.Open(lode.Use(store), lode.WithFlatPaths()).Blobs(ctx, "events")
		if err != nil {
			t.Fatal(err)
		}
		snap, err := ds.Write(ctx, []byte("payload"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "events/latest"); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.RecoverHead(ctx, lode.Use(store), "events", maintain.WithFlatPaths())
		if err != nil || rep.Action != maintain.RecoveryCreatedPointer || rep.HeadID != snap.ID {
			t.Fatalf("RecoverHead(pointerless) = %+v, %v", rep, err)
		}
	})

	t.Run("abandoned unrecoverable head fences commit and rewinds to committed parent", func(t *testing.T) {
		store, good := seedSingleUnpartitionedHead(t)
		abandoned := lode.SnapshotID(history.NewID())
		if err := store.CompareAndSwap(ctx, "datasets/events/latest", string(good.ID), string(abandoned)); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.RecoverHead(ctx, lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryRewoundAbandoned || rep.PreviousHeadID != abandoned || rep.HeadID != good.ID {
			t.Fatalf("RecoverHead(abandoned) = %+v, %v", rep, err)
		}
		if ok, _ := store.Exists(ctx, "datasets/events/aborted/"+string(abandoned)+".json"); !ok {
			t.Fatal("expected aborted fence marker written")
		}
	})
}

func makePreCanonicalFormat10(t *testing.T, store lode.Store, id lode.SnapshotID, part string) {
	t.Helper()
	canonKey := "datasets/events/segments/" + string(id) + "/manifest.json"
	m := decodeRawMap(t, store, canonKey)
	m["format_version"] = "1.0.0"
	delete(m, "publication_protocol")
	delete(m, "partition_index")
	delete(m, "partition_keys")
	delete(m, "codec_description")
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	partKey := "datasets/events/partitions/" + part + "/segments/" + string(id) + "/manifest.json"
	if err := store.Put(t.Context(), partKey, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	for _, del := range []string{
		canonKey,
		"datasets/events/partitions/" + part + "/segments/" + string(id) + "/reference",
	} {
		if err := store.Delete(t.Context(), del); err != nil {
			t.Fatal(err)
		}
	}
}

func makeLegacy12WithoutRefs(t *testing.T, store lode.Store, id lode.SnapshotID, parts ...string) {
	t.Helper()
	canonKey := "datasets/events/segments/" + string(id) + "/manifest.json"
	m := decodeRawMap(t, store, canonKey)
	m["format_version"] = "1.2.0"
	delete(m, "publication_protocol")
	delete(m, "partition_index")
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), canonKey); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), canonKey, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
	for _, p := range parts {
		errs.IgnoreError(store.Delete(t.Context(), "datasets/events/partitions/"+p+"/segments/"+string(id)+"/reference"))
	}
}

func makeLegacy12WithPartCopy(t *testing.T, store lode.Store, id lode.SnapshotID, part string) {
	t.Helper()
	makeLegacy12WithoutRefs(t, store, id, part)
	canonKey := "datasets/events/segments/" + string(id) + "/manifest.json"
	rc, err := store.Get(t.Context(), canonKey)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(rc); err != nil {
		t.Fatal(err)
	}
	errs.DiscardClose(rc)
	partKey := "datasets/events/partitions/" + part + "/segments/" + string(id) + "/manifest.json"
	if err := store.Put(t.Context(), partKey, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
}

func makeInterruptedExpiry(t *testing.T, store lode.Store, ds *lode.Records[lode.D], snap *lode.Snapshot) {
	t.Helper()
	if _, err := ds.Expire(t.Context(), lode.ExpireRequest{IDs: []lode.SnapshotID{snap.ID}}); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), snap.Objects[0].Path, strings.NewReader("{}\n")); err != nil {
		t.Fatal(err)
	}
}

func decodeRawMap(t *testing.T, store lode.Store, key string) map[string]any {
	t.Helper()
	rc, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { errs.DiscardClose(rc) }()
	var m map[string]any
	if err := json.NewDecoder(rc).Decode(&m); err != nil {
		t.Fatal(err)
	}
	return m
}
