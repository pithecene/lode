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

	store := lode.NewMemory()
	layout := lode.Hive("day", "run_id")
	ds, err := lode.Open(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}

	s1, err := ds.Write(t.Context(), lode.R(lode.D{"day": "2026-11-26", "run_id": "r1", "v": 1}), nil)
	if err != nil {
		t.Fatal(err)
	}
	s2, err := ds.Write(t.Context(), lode.R(
		lode.D{"day": "2026-11-27", "run_id": "r2", "v": 2},
		lode.D{"day": "2026-11-27", "run_id": "r3", "v": 3},
	), nil)
	if err != nil {
		t.Fatal(err)
	}
	sExpired, err := ds.Write(t.Context(), lode.R(lode.D{"day": "2026-11-27", "run_id": "r-gone", "v": 9}), nil)
	if err != nil {
		t.Fatal(err)
	}
	s3, err := ds.Write(t.Context(), lode.R(lode.D{"day": "2026-11-28", "run_id": "r4", "v": 4}), nil)
	if err != nil {
		t.Fatal(err)
	}

	makePreCanonicalFormat10(t, store, s1.ID, "day=2026-11-26/run_id=r1")
	makeLegacy12WithoutRefs(t, store, s2.ID, "day=2026-11-27/run_id=r2", "day=2026-11-27/run_id=r3")
	makeInterruptedExpiry(t, store, ds, sExpired)
	makeLegacy12WithPartCopy(t, store, s3.ID, "day=2026-11-28/run_id=r4")
	if err := store.Delete(t.Context(), "datasets/events/index-complete.json"); err != nil {
		t.Fatal(err)
	}

	assertPreMigrationIncomplete(t, store, layout)

	dryRep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events", maintain.WithDryRun())
	if err != nil {
		t.Fatalf("MigrateIndexFirst(DryRun) = %v", err)
	}
	if !dryRep.DryRun || dryRep.PromotedManifests != 1 || dryRep.BackfilledReferences != 4 || !slices.Equal(dryRep.SettledSnapshots, []lode.SnapshotID{sExpired.ID}) {
		t.Fatalf("unexpected dry-run report: %+v", dryRep)
	}
	if ok, _ := store.Exists(t.Context(), "datasets/events/index-complete.json"); ok {
		t.Fatal("DryRun created index-complete.json")
	}

	liveRep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events")
	if err != nil {
		t.Fatalf("MigrateIndexFirst = %v", err)
	}
	if liveRep.AlreadyMigrated || liveRep.ActivationSnapshotID == "" || liveRep.PromotedManifests != 1 || liveRep.BackfilledReferences != 4 {
		t.Fatalf("unexpected live migration report: %+v", liveRep)
	}

	audit, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](store), "events")
	if err != nil || !audit.Healthy() || !audit.IndexComplete || !audit.IndexMarkerPresent {
		t.Fatalf("post-migration VerifyDataset = %+v, %v", audit, err)
	}

	assertPostMigrationComplete(t, store, layout, map[string]lode.SnapshotID{
		"day=2026-11-26/run_id=r1": s1.ID,
		"day=2026-11-27/run_id=r2": s2.ID,
		"day=2026-11-27/run_id=r3": s2.ID,
		"day=2026-11-28/run_id=r4": s3.ID,
	})

	again, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events")
	if err != nil || !again.AlreadyMigrated || again.ActivationSnapshotID != "" {
		t.Fatalf("second MigrateIndexFirst = %+v, %v; want AlreadyMigrated=true", again, err)
	}
}

func assertPreMigrationIncomplete(t *testing.T, store lode.Store, layout lode.Layout) {
	t.Helper()
	preView, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	if ok, iErr := preView.IndexComplete(t.Context()); iErr != nil || ok {
		t.Fatalf("pre-migration view IndexComplete(ctx) = %t, %v; want false, nil", ok, iErr)
	}
	r2Part, err := lode.ParsePartitionPath("day=2026-11-27/run_id=r2")
	if err != nil {
		t.Fatal(err)
	}
	var reqErr error
	for _, mErr := range preView.Manifests(t.Context(), r2Part, lode.ManifestListOptions{RequireComplete: true}) {
		if mErr != nil {
			reqErr = mErr
			break
		}
	}
	if !errors.Is(reqErr, lode.ErrIndexIncomplete) {
		t.Fatalf("pre-migration Manifests(RequireComplete) = %v, want ErrIndexIncomplete", reqErr)
	}
}

func assertPostMigrationComplete(t *testing.T, store lode.Store, layout lode.Layout, wantByPart map[string]lode.SnapshotID) {
	t.Helper()
	postView, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	if ok, iErr := postView.IndexComplete(t.Context()); iErr != nil || !ok {
		t.Fatalf("post-migration view IndexComplete(ctx) = %t, %v; want true, nil", ok, iErr)
	}
	for part, want := range wantByPart {
		pp, pErr := lode.ParsePartitionPath(part)
		if pErr != nil {
			t.Fatal(pErr)
		}
		var got []lode.SnapshotID
		for loaded, mErr := range postView.Manifests(t.Context(), pp, lode.ManifestListOptions{RequireComplete: true}) {
			if mErr != nil {
				t.Fatalf("Manifests(%s) = %v", part, mErr)
			}
			got = append(got, loaded.Ref.ID)
		}
		if !slices.Equal(got, []lode.SnapshotID{want}) {
			t.Fatalf("Manifests(%s) = %v, want [%s]", part, got, want)
		}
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

	t.Run("concurrent 1.3.0 writer during activation succeeds with retry", func(t *testing.T) {
		base, layoutOpt := seedOnlineMigrationBase(t)
		hooked := &casHookStore{Store: base}
		var concurrentSnap *lode.Snapshot
		hooked.beforeCAS = func() {
			w2, wErr := lode.Open(lode.Use(base)).Records(t.Context(), "events", lode.JSONL[lode.D](), layoutOpt)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			concurrentSnap, wErr = w2.Write(t.Context(), lode.R(lode.D{"day": "d2"}), nil)
			if wErr != nil {
				t.Error(wErr)
			}
		}

		rep, err := maintain.MigrateIndexFirst(
			t.Context(),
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
			w2, wErr := lode.Open(lode.Use(base)).Records(t.Context(), "events", lode.JSONL[lode.D](), layoutOpt)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			s2, wErr := w2.Write(t.Context(), lode.R(lode.D{"day": "d2"}), nil)
			if wErr != nil {
				t.Error(wErr)
				return
			}
			// Downgrade s2 to simulate an unfenced 1.2.0 writer appending mid-migration.
			makeLegacy12WithoutRefs(t, base, s2.ID, "day=d2")
		}

		_, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](hooked), "events", maintain.WithRetry(2), maintain.WithRetryBaseDelay(time.Millisecond))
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

	t.Run("committed head returns RecoveryNone", func(t *testing.T) {
		store, snap := seedSingleUnpartitionedHead(t)
		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryNone || rep.HeadID != snap.ID {
			t.Fatalf("RecoverHead(committed) = %+v, %v", rep, err)
		}
	})

	t.Run("staged pending commit completes canonical manifest", func(t *testing.T) {
		store := lode.NewMemory()
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("manifest lost"), "/manifest.json")
		ds, err := lode.Open(lode.Use(faulty)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ds.Write(t.Context(), lode.R(lode.D{"day": "d1", "n": 42}), nil); err == nil {
			t.Fatal("expected pending commit error")
		}

		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryCompletedStaged || rep.HeadID == "" {
			t.Fatalf("RecoverHead(staged) = %+v, %v", rep, err)
		}
		view, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D]())
		if err != nil {
			t.Fatalf("OpenReadOnly after RecoverHead = %v", err)
		}
		rows, err := view.Read(t.Context(), rep.HeadID)
		if err != nil || len(rows) != 1 || rows[0]["day"] != "d1" {
			t.Fatalf("Read(recovered) = %v, %v", rows, err)
		}
	})

	t.Run("pointerless dataset creates latest pointer", func(t *testing.T) {
		store := lode.NewMemory()
		ds, err := lode.Open(lode.Use(store), lode.WithFlatPaths()).Blobs(t.Context(), "events")
		if err != nil {
			t.Fatal(err)
		}
		snap, err := ds.Write(t.Context(), []byte("payload"), nil)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), "events/latest"); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events", maintain.WithFlatPaths())
		if err != nil || rep.Action != maintain.RecoveryCreatedPointer || rep.HeadID != snap.ID {
			t.Fatalf("RecoverHead(pointerless) = %+v, %v", rep, err)
		}
	})

	t.Run("abandoned unrecoverable head fences commit and rewinds to committed parent", func(t *testing.T) {
		store, good := seedSingleUnpartitionedHead(t)
		abandoned := lode.SnapshotID(history.NewID())
		if err := store.CompareAndSwap(t.Context(), "datasets/events/latest", string(good.ID), string(abandoned)); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryRewoundAbandoned || rep.PreviousHeadID != abandoned || rep.HeadID != good.ID {
			t.Fatalf("RecoverHead(abandoned) = %+v, %v", rep, err)
		}
		if ok, _ := store.Exists(t.Context(), "datasets/events/aborted/"+string(abandoned)+".json"); !ok {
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

func TestMaintain_BlobCodecTombstoneAndAmbiguousCAS(t *testing.T) {
	t.Parallel()

	t.Run("migrating legacy blob dataset preserves readable single-object head", func(t *testing.T) {
		store := lode.NewMemory()
		blobs, err := lode.Open(lode.Use(store)).Blobs(t.Context(), "raw", lode.WithChecksum(lode.SHA256()))
		if err != nil {
			t.Fatal(err)
		}
		s1, err := blobs.Write(t.Context(), []byte("blob-payload"), nil)
		if err != nil {
			t.Fatal(err)
		}
		canon := "datasets/raw/snapshots/" + string(s1.ID) + "/manifest.json"
		m := decodeRawMap(t, store, canon)
		m["format_version"] = "1.2.0"
		delete(m, "publication_protocol")
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), canon); err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), canon, bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "raw")
		if err != nil || rep.ActivationSnapshotID == "" {
			t.Fatalf("MigrateIndexFirst(blob) = %+v, %v", rep, err)
		}
		view, err := lode.OpenReadOnly(lode.Use(store)).Blobs(t.Context(), "raw")
		if err != nil {
			t.Fatalf("OpenReadOnly(Blobs) = %v", err)
		}
		got, err := view.Read(t.Context(), rep.ActivationSnapshotID)
		if err != nil || !bytes.Equal(got, []byte("blob-payload")) {
			t.Fatalf("Read(activation blob) = %q, %v; want blob-payload", got, err)
		}
	})

	t.Run("format 1.0.0 non-jsonl codec requires WithCodecDescription", func(t *testing.T) {
		store, snap := seedSingleUnpartitionedHead(t)
		canon := "datasets/events/snapshots/" + string(snap.ID) + "/manifest.json"
		m := decodeRawMap(t, store, canon)
		m["format_version"] = "1.0.0"
		m["codec"] = "parquet"
		delete(m, "publication_protocol")
		delete(m, "codec_description")
		raw, err := json.Marshal(m)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(t.Context(), canon); err != nil {
			t.Fatal(err)
		}
		if err := store.Put(t.Context(), canon, bytes.NewReader(raw)); err != nil {
			t.Fatal(err)
		}

		if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events"); !errors.Is(err, lode.ErrSettingsMismatch) {
			t.Fatalf("MigrateIndexFirst without WithCodecDescription = %v, want ErrSettingsMismatch", err)
		}
		rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events", maintain.WithCodecDescription(`{"fields":["n"]}`))
		if err != nil || rep.ActivationSnapshotID == "" {
			t.Fatalf("MigrateIndexFirst with WithCodecDescription = %+v, %v", rep, err)
		}
		act := decodeRawMap(t, store, "datasets/events/snapshots/"+string(rep.ActivationSnapshotID)+"/manifest.json")
		if act["codec_description"] != `{"fields":["n"]}` {
			t.Fatalf("activation codec_description = %v", act["codec_description"])
		}
	})

	t.Run("contradicted legacy partition copy halts migration without deleting data", func(t *testing.T) {
		store := lode.NewMemory()
		ds, err := lode.Open(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		s1, err := ds.Write(t.Context(), lode.R(lode.D{"day": "d1", "n": 1}), nil)
		if err != nil {
			t.Fatal(err)
		}
		s2, err := ds.Write(t.Context(), lode.R(lode.D{"day": "d2", "n": 2}), nil)
		if err != nil {
			t.Fatal(err)
		}
		makePreCanonicalFormat10(t, store, s1.ID, "day=d1")
		makeLegacy12WithoutRefs(t, store, s2.ID, "day=d2")
		if err := store.Delete(t.Context(), "datasets/events/index-complete.json"); err != nil {
			t.Fatal(err)
		}
		// Write a contradicted tombstone for s1 (mismatched manifest_created_at).
		badTomb := `{"snapshot_id":"` + string(s1.ID) + `","requested_at":"2026-11-28T00:00:00Z","manifest_created_at":"1999-01-01T00:00:00Z","objects":[]}`
		if err := store.Put(t.Context(), "datasets/events/expired/"+string(s1.ID), strings.NewReader(badTomb)); err != nil {
			t.Fatal(err)
		}

		if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events"); !errors.Is(err, lode.ErrManifestInvalid) {
			t.Fatalf("MigrateIndexFirst with contradicted tombstone = %v, want ErrManifestInvalid", err)
		}
		if ok, _ := store.Exists(t.Context(), s1.Objects[0].Path); !ok {
			t.Fatal("contradicted tombstone deleted snapshot data")
		}
	})
}

type appliedErrorCASStore struct {
	lode.Store
	appliedErr error
}

func (s *appliedErrorCASStore) CompareAndSwap(ctx context.Context, p, expected, replacement string) error {
	if err := s.Store.CompareAndSwap(ctx, p, expected, replacement); err != nil {
		return err
	}
	return s.appliedErr
}

func TestMaintain_RecoverFenceReuseMalformedPointerAndAppliedCAS(t *testing.T) {
	t.Parallel()

	t.Run("malformed latest pointer is rejected before writing outside dataset", func(t *testing.T) {
		store, good := seedSingleUnpartitionedHead(t)
		if err := store.CompareAndSwap(t.Context(), "datasets/events/latest", string(good.ID), "../../other/aborted/123"); err != nil {
			t.Fatal(err)
		}
		if _, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events"); !errors.Is(err, lode.ErrManifestInvalid) {
			t.Fatalf("RecoverHead(malformed) = %v, want ErrManifestInvalid", err)
		}
		keys, err := store.List(t.Context(), "datasets/other/")
		if err != nil || len(keys) != 0 {
			t.Fatalf("unexpected cross-dataset writes: %v, %v", keys, err)
		}
	})

	t.Run("retrying RecoverHead reuses valid existing abort fence", func(t *testing.T) {
		store, good := seedSingleUnpartitionedHead(t)
		abandoned := lode.SnapshotID(history.NewID())
		if err := store.CompareAndSwap(t.Context(), "datasets/events/latest", string(good.ID), string(abandoned)); err != nil {
			t.Fatal(err)
		}
		faulty := testutil.NewFaultStore(store)
		faulty.SetCASError(errors.New("injected CAS failure"), "datasets/events/latest")
		if _, err := maintain.RecoverHead(t.Context(), lode.Use[lode.Store](faulty), "events"); err == nil {
			t.Fatal("expected first RecoverHead failure on CAS")
		}
		time.Sleep(2 * time.Millisecond)
		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rep.Action != maintain.RecoveryRewoundAbandoned || rep.HeadID != good.ID {
			t.Fatalf("retried RecoverHead = %+v, %v", rep, err)
		}
	})

	t.Run("activation CAS error that applied completes canonical manifest", func(t *testing.T) {
		base, _ := seedOnlineMigrationBase(t)
		wrapped := &appliedErrorCASStore{Store: base, appliedErr: errors.New("syncPublishedDir failed")}
		rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](wrapped), "events")
		if err != nil || rep.ActivationSnapshotID == "" {
			t.Fatalf("MigrateIndexFirst(applied CAS error) = %+v, %v", rep, err)
		}
		if ok, _ := base.Exists(t.Context(), "datasets/events/segments/"+string(rep.ActivationSnapshotID)+"/manifest.json"); !ok {
			t.Fatal("expected activation canonical manifest published after reconciled CAS")
		}
	})
}
