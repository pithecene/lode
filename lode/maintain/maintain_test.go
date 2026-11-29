package maintain_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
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

func mustWriteD(t *testing.T, ds *lode.Records[lode.D], rows ...lode.D) *lode.Snapshot {
	t.Helper()
	snap, err := ds.Write(t.Context(), lode.R(rows...), nil)
	if err != nil {
		t.Fatal(err)
	}
	return snap
}

func openHiveDayRunEvents(t *testing.T) (lode.RangeStore, *lode.Records[lode.D], lode.Layout) {
	t.Helper()
	store := lode.NewMemory()
	layout := lode.Hive("day", "run_id")
	ds, err := lode.Open(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	return store, ds, layout
}

func TestMigrateIndexFirst_MixedLegacyHiveDatasetAndEquivalence(t *testing.T) {
	t.Parallel()

	store, ds, layout := openHiveDayRunEvents(t)

	s1 := mustWriteD(t, ds, lode.D{"day": "2026-11-26", "run_id": "r1", "v": 1})
	s2 := mustWriteD(t, ds,
		lode.D{"day": "2026-11-27", "run_id": "r2", "v": 2},
		lode.D{"day": "2026-11-27", "run_id": "r3", "v": 3},
	)
	sExpired := mustWriteD(t, ds, lode.D{"day": "2026-11-27", "run_id": "r-gone", "v": 9})
	s3 := mustWriteD(t, ds, lode.D{"day": "2026-11-28", "run_id": "r4", "v": 4})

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

func mutateRawManifest(t testing.TB, store lode.Store, canonKey string, fn func(map[string]any)) {
	t.Helper()
	m := decodeRawMap(t, store, canonKey)
	fn(m)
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
}

func makeLegacy12WithoutRefs(t *testing.T, store lode.Store, id lode.SnapshotID, parts ...string) {
	t.Helper()
	canonKey := "datasets/events/segments/" + string(id) + "/manifest.json"
	mutateRawManifest(t, store, canonKey, func(m map[string]any) {
		m["format_version"] = "1.2.0"
		delete(m, "publication_protocol")
		delete(m, "partition_index")
	})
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

func decodeRawMap(t testing.TB, store lode.Store, key string) map[string]any {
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
		mutateRawManifest(t, store, canon, func(m map[string]any) {
			m["format_version"] = "1.2.0"
			delete(m, "publication_protocol")
		})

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
		mutateRawManifest(t, store, canon, func(m map[string]any) {
			m["format_version"] = "1.0.0"
			m["codec"] = "parquet"
			delete(m, "publication_protocol")
			delete(m, "codec_description")
		})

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

func assertRecoverHeadErrorAndEmptyPrefix(t *testing.T, callStore, listStore lode.Store, wantErr error, emptyPrefix string) {
	t.Helper()
	if _, err := maintain.RecoverHead(t.Context(), lode.Use[lode.Store](callStore), "events"); !errors.Is(err, wantErr) {
		t.Fatalf("RecoverHead = %v, want %v", err, wantErr)
	}
	keys, err := listStore.List(t.Context(), emptyPrefix)
	if err != nil || len(keys) != 0 {
		t.Fatalf("expected no keys under %s, got %v, %v", emptyPrefix, keys, err)
	}
}

func TestMaintain_RecoverFenceReuseMalformedPointerAndAppliedCAS(t *testing.T) {
	t.Parallel()

	t.Run("malformed latest pointer is rejected before writing outside dataset", func(t *testing.T) {
		store, good := seedSingleUnpartitionedHead(t)
		if err := store.CompareAndSwap(t.Context(), "datasets/events/latest", string(good.ID), "../../other/aborted/123"); err != nil {
			t.Fatal(err)
		}
		assertRecoverHeadErrorAndEmptyPrefix(t, store, store, lode.ErrManifestInvalid, "datasets/other/")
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
		testutil.AwaitClockPast(t, string(abandoned))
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

func writeSyntheticUnpartitionedManifest(t *testing.T, store lode.Store, id, parent lode.SnapshotID) {
	t.Helper()
	raw := fmt.Sprintf(`{"schema_name":"lode-manifest","format_version":"1.3.0","publication_protocol":"canonical-v1","dataset_id":"events","snapshot_id":%q,"parent_snapshot_id":%q,"created_at":"2026-11-29T00:00:00Z","metadata":{},"objects":[],"row_count":0,"codec":"jsonl","compressor":"noop","partitioner":"noop"}`,
		id, parent)
	if err := store.Put(t.Context(), "datasets/events/snapshots/"+string(id)+"/manifest.json", strings.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
}

func TestRecoverHead_FollowsParentLineageAndFailsClosedOnAmbiguity(t *testing.T) {
	t.Parallel()

	t.Run("selects commit-order child even when child SnapshotID sorts before parent", func(t *testing.T) {
		store := lode.NewMemory()
		parentID := lode.SnapshotID("1799000000000000200-0123456789abcdef")
		childID := lode.SnapshotID("1799000000000000100-fedcba9876543210")
		writeSyntheticUnpartitionedManifest(t, store, parentID, "")
		writeSyntheticUnpartitionedManifest(t, store, childID, parentID)

		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil {
			t.Fatalf("RecoverHead(pointerless skewed) = %v", err)
		}
		if rep.Action != maintain.RecoveryCreatedPointer || rep.HeadID != childID {
			t.Fatalf("RecoverHead selected %s (%s), want commit-order tip %s", rep.HeadID, rep.Action, childID)
		}

		abandoned := lode.SnapshotID("1799000000000000300-1111111111111111")
		if err := store.CompareAndSwap(t.Context(), "datasets/events/latest", string(childID), string(abandoned)); err != nil {
			t.Fatal(err)
		}
		rewound, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rewound.Action != maintain.RecoveryRewoundAbandoned || rewound.HeadID != childID {
			t.Fatalf("RecoverHead(abandoned skewed) = %+v, %v; want %s", rewound, err, childID)
		}
	})

	t.Run("excludes genesis segment superseded by settled tombstone", func(t *testing.T) {
		store := lode.NewMemory()
		s1 := lode.SnapshotID("1799000000000000500-0000000000000001")
		s2Expired := lode.SnapshotID("1799000000000000400-0000000000000002")
		s3Tip := lode.SnapshotID("1799000000000000300-0000000000000003")
		writeSyntheticUnpartitionedManifest(t, store, s1, "")
		writeSyntheticUnpartitionedManifest(t, store, s3Tip, s2Expired)
		tomb := fmt.Sprintf(`{"snapshot_id":%q,"requested_at":"2026-11-29T00:00:00Z","manifest_created_at":"2026-11-29T00:00:00Z","objects":[]}`, s2Expired)
		if err := store.Put(t.Context(), "datasets/events/expired/"+string(s2Expired), strings.NewReader(tomb)); err != nil {
			t.Fatal(err)
		}

		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events")
		if err != nil || rep.HeadID != s3Tip {
			t.Fatalf("RecoverHead(post-tombstone tip) = %+v, %v; want %s", rep, err, s3Tip)
		}
	})

	t.Run("fails closed on forked lineage until WithTargetHead disambiguates", func(t *testing.T) {
		store := lode.NewMemory()
		root := lode.SnapshotID("1799000000000000100-0000000000000001")
		branchA := lode.SnapshotID("1799000000000000200-000000000000000a")
		branchB := lode.SnapshotID("1799000000000000300-000000000000000b")
		writeSyntheticUnpartitionedManifest(t, store, root, "")
		writeSyntheticUnpartitionedManifest(t, store, branchA, root)
		writeSyntheticUnpartitionedManifest(t, store, branchB, root)

		if _, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events"); !errors.Is(err, lode.ErrHeadUncommitted) {
			t.Fatalf("RecoverHead(forked) = %v, want ErrHeadUncommitted", err)
		}
		if _, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events", maintain.WithTargetHead(root)); !errors.Is(err, lode.ErrInvalidArgument) {
			t.Fatalf("RecoverHead(non-terminal WithTargetHead) = %v, want ErrInvalidArgument", err)
		}
		rep, err := maintain.RecoverHead(t.Context(), lode.Use(store), "events", maintain.WithTargetHead(branchA))
		if err != nil || rep.HeadID != branchA {
			t.Fatalf("RecoverHead(WithTargetHead) = %+v, %v; want %s", rep, err, branchA)
		}
	})
}

func seedRestartableLegacyHive(t *testing.T) (lode.RangeStore, lode.Layout) {
	t.Helper()
	store, ds, layout := openHiveDayRunEvents(t)
	s1 := mustWriteD(t, ds, lode.D{"day": "2026-11-26", "run_id": "r1", "n": 1})
	s2 := mustWriteD(t, ds, lode.D{"day": "2026-11-27", "run_id": "r2", "n": 2})
	makePreCanonicalFormat10(t, store, s1.ID, "day=2026-11-26/run_id=r1")
	makeLegacy12WithoutRefs(t, store, s2.ID, "day=2026-11-27/run_id=r2")
	if err := store.Delete(t.Context(), "datasets/events/index-complete.json"); err != nil {
		t.Fatal(err)
	}
	return store, layout
}

func TestMigrateIndexFirst_RestartabilityAndInventoryEquivalence(t *testing.T) {
	t.Parallel()
	for _, failTarget := range []string{"/manifest.json", "/reference", "index-complete.json"} {
		t.Run("interrupted_at_"+strings.TrimPrefix(failTarget, "/"), func(t *testing.T) {
			store, layout := seedRestartableLegacyHive(t)

			beforeRows := readAllDatasetRows(t, store, layout)
			faulty := testutil.NewFaultStore(store)
			faulty.SetPutError(errors.New("injected mid-migration Put failure"), failTarget)
			if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use[lode.Store](faulty), "events"); err == nil {
				t.Fatalf("expected failure on %s", failTarget)
			}

			rep, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events", maintain.WithMaxConcurrency(8))
			if err != nil || rep.AlreadyMigrated {
				t.Fatalf("resumed MigrateIndexFirst = %+v, %v", rep, err)
			}
			if failTarget == "index-complete.json" && rep.ActivationSnapshotID != "" {
				t.Fatalf("resumed marker-only MigrateIndexFirst created duplicate activation %s", rep.ActivationSnapshotID)
			}
			afterRows := readAllDatasetRows(t, store, layout)
			if !slices.Equal(beforeRows, afterRows) {
				t.Fatalf("committed row inventory drifted across resumed migration: got %v, want %v", afterRows, beforeRows)
			}
			idem, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(store), "events")
			if err != nil || !idem.AlreadyMigrated {
				t.Fatalf("idempotent MigrateIndexFirst = %+v, %v", idem, err)
			}
		})
	}
}

func readAllDatasetRows(t *testing.T, store lode.Store, layout lode.Layout) []string {
	t.Helper()
	view, err := lode.OpenReadOnly(lode.Use(store)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		t.Fatal(err)
	}
	snaps, err := view.Snapshots(t.Context())
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for _, s := range snaps {
		rows, rErr := view.Read(t.Context(), s.ID)
		if rErr != nil {
			t.Fatal(rErr)
		}
		for _, r := range rows {
			b, mErr := json.Marshal(r)
			if mErr != nil {
				t.Fatal(mErr)
			}
			out = append(out, string(b))
		}
	}
	slices.Sort(out)
	return out
}

func BenchmarkMigrateIndexFirst(b *testing.B) {
	layout := lode.Hive("day", "run_id")
	for b.Loop() {
		b.StopTimer()
		mem := lode.NewMemory()
		ds, err := lode.Open(lode.Use(mem)).Records(b.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(layout))
		if err != nil {
			b.Fatal(err)
		}
		for i := range 50 {
			snap, wErr := ds.Write(b.Context(), lode.R(lode.D{
				"day":    fmt.Sprintf("2026-11-%02d", (i%28)+1),
				"run_id": fmt.Sprintf("r-%03d", i),
				"seq":    i,
			}), nil)
			if wErr != nil {
				b.Fatal(wErr)
			}
			refKey := fmt.Sprintf("datasets/events/partitions/day=2026-11-%02d/run_id=r-%03d/segments/%s/reference", (i%28)+1, i, snap.ID)
			if dErr := mem.Delete(b.Context(), refKey); dErr != nil {
				b.Fatal(dErr)
			}
			mutateRawManifest(b, mem, "datasets/events/segments/"+string(snap.ID)+"/manifest.json", func(m map[string]any) {
				m["format_version"] = "1.2.0"
				delete(m, "publication_protocol")
				delete(m, "partition_index")
			})
		}
		if err := mem.Delete(b.Context(), "datasets/events/index-complete.json"); err != nil {
			b.Fatal(err)
		}
		meter := testutil.NewRequestMeter(mem)
		b.ReportAllocs()
		b.StartTimer()
		stats := meter.Measure(func() {
			rep, mErr := maintain.MigrateIndexFirst(b.Context(), lode.Use[lode.Store](meter), "events")
			if mErr != nil || rep.BackfilledReferences != 50 {
				b.Fatalf("MigrateIndexFirst = %+v, %v", rep, mErr)
			}
		})
		b.ReportMetric(float64(stats.Lists), "lists/op")
		b.ReportMetric(float64(stats.Gets), "gets/op")
		b.ReportMetric(float64(stats.Puts), "puts/op")
	}
}

func TestMaintain_ConcurrencyValidationAndConcurrentRemovalFence(t *testing.T) {
	t.Parallel()

	if _, err := maintain.MigrateIndexFirst(t.Context(), lode.Use(lode.NewMemory()), "events", maintain.WithMaxConcurrency(0)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("maintain.WithMaxConcurrency(0) = %v, want ErrInvalidArgument", err)
	}
	if _, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](lode.NewMemory()), "events", inspect.WithMaxConcurrency(0)); !errors.Is(err, lode.ErrInvalidArgument) {
		t.Fatalf("inspect.WithMaxConcurrency(0) = %v, want ErrInvalidArgument", err)
	}

	t.Run("concurrent RemoveDataset during staged recovery cleans up published manifest", func(t *testing.T) {
		mem := lode.NewMemory()
		faulty := testutil.NewFaultStore(mem)
		faulty.SetPutError(errors.New("canonical manifest lost"), "/manifest.json")
		ds, err := lode.Open(lode.Use[lode.Store](faulty)).Records(t.Context(), "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ds.Write(t.Context(), lode.R(lode.D{"day": "d1"}), nil); err == nil {
			t.Fatal("expected pending commit error")
		}

		hooked := testutil.NewFaultStore(mem)
		removed := false
		hooked.SetAfterPut(func(p string, putErr error) {
			if putErr == nil && !removed && strings.HasSuffix(p, "/manifest.json") {
				removed = true
				errs.IgnoreError(mem.Delete(t.Context(), "datasets/events/latest"))
				errs.IgnoreError(mem.Put(t.Context(), "datasets/events/latest", strings.NewReader(history.RemovedPointer)))
			}
		})
		assertRecoverHeadErrorAndEmptyPrefix(t, hooked, mem, lode.ErrRemoved, "datasets/events/segments/")
	})

	t.Run("recoverAbandoned deletes abort fence when canonical manifest appears concurrently", func(t *testing.T) {
		mem, good := seedSingleUnpartitionedHead(t)
		abandoned := lode.SnapshotID("1799000000000000900-1234567890abcdef")
		if err := mem.CompareAndSwap(t.Context(), "datasets/events/latest", string(good.ID), string(abandoned)); err != nil {
			t.Fatal(err)
		}
		hooked := testutil.NewFaultStore(mem)
		hooked.SetAfterPut(func(p string, putErr error) {
			if putErr == nil && strings.Contains(p, "/aborted/") {
				writeSyntheticUnpartitionedManifest(t, mem, abandoned, good.ID)
			}
		})
		rep, err := maintain.RecoverHead(t.Context(), lode.Use[lode.Store](hooked), "events")
		if err != nil || rep.Action != maintain.RecoveryNone || rep.HeadID != abandoned {
			t.Fatalf("RecoverHead(concurrent canonical) = %+v, %v", rep, err)
		}
		if ok, _ := mem.Exists(t.Context(), "datasets/events/aborted/"+string(abandoned)+".json"); ok {
			t.Fatal("expected abort fence deleted when canonical manifest appeared concurrently")
		}
	})
}
