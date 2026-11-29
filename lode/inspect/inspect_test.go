package inspect_test

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/pithecene/lode/internal/errs"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
)

func TestVerifyDataset_HealthyIndexFirstAndFlat(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	store := lode.NewMemory()
	ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day", "run_id")))
	if err != nil {
		t.Fatal(err)
	}
	snap, err := ds.Write(ctx, lode.R(
		lode.D{"day": "2026-11-28", "run_id": "r1", "n": 1},
		lode.D{"day": "2026-11-28", "run_id": "r2", "n": 2},
	), nil)
	if err != nil {
		t.Fatal(err)
	}

	rep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events")
	if err != nil {
		t.Fatalf("VerifyDataset = %v", err)
	}
	if !rep.Healthy() || !rep.IndexComplete || !rep.IndexMarkerPresent || rep.HeadState != inspect.HeadCommitted || rep.HeadID != snap.ID {
		t.Fatalf("unexpected healthy Hive report: %+v", rep)
	}
	if !slices.Equal(rep.FormatVersions, []string{"1.3.0"}) || !slices.Equal(rep.PublicationProtocols, []string{lode.PublicationProtocolIndexFirst}) {
		t.Fatalf("versions/protocols = %v / %v", rep.FormatVersions, rep.PublicationProtocols)
	}

	flatStore := lode.NewMemory()
	blobs, err := lode.Open(lode.Use(flatStore), lode.WithFlatPaths()).Blobs(ctx, "raw")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := blobs.Write(ctx, []byte("payload"), nil); err != nil {
		t.Fatal(err)
	}
	flatRep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](flatStore), "raw", inspect.WithFlatPaths())
	if err != nil || !flatRep.Healthy() || !flatRep.IndexComplete || !flatRep.Flat {
		t.Fatalf("flat VerifyDataset = %+v, %v", flatRep, err)
	}
}

func TestVerifyDataset_DetectsLegacyGapsPendingHeadsAndIssues(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("legacy pre-canonical, missing reference, incomplete expiry, and orphan", func(t *testing.T) {
		store := lode.NewMemory()
		ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
		if err != nil {
			t.Fatal(err)
		}
		preSnap, err := ds.Write(ctx, lode.R(lode.D{"day": "d1"}), nil)
		if err != nil {
			t.Fatal(err)
		}
		expSnap, err := ds.Write(ctx, lode.R(lode.D{"day": "d2"}), nil)
		if err != nil {
			t.Fatal(err)
		}
		headSnap, err := ds.Write(ctx, lode.R(lode.D{"day": "d3"}), nil)
		if err != nil {
			t.Fatal(err)
		}

		// Convert preSnap into a pre-canonical 1.2.0 snapshot.
		downgradeToPreCanonical12(t, store, "events", preSnap.ID, "day=d1")

		// Remove headSnap's partition reference and index-complete.json, downgrading head to 1.2.0.
		downgradeCanonicalTo12(t, store, "datasets/events/segments/"+string(headSnap.ID)+"/manifest.json")
		if err := store.Delete(ctx, "datasets/events/partitions/day=d3/segments/"+string(headSnap.ID)+"/reference"); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "datasets/events/index-complete.json"); err != nil {
			t.Fatal(err)
		}

		// Leave an incomplete tombstone expiry for expSnap (tombstone present, data still present).
		tombRaw := fmt.Sprintf(`{"snapshot_id":%q,"requested_at":"2026-11-28T00:00:00Z","manifest_created_at":"2026-11-28T00:00:00Z","objects":[{"path":%q,"size_bytes":%d}]}`,
			expSnap.ID, expSnap.Objects[0].Path, expSnap.Objects[0].SizeBytes)
		if err := store.Put(ctx, "datasets/events/expired/"+string(expSnap.ID), strings.NewReader(tombRaw)); err != nil {
			t.Fatal(err)
		}
		if err := store.Delete(ctx, "datasets/events/segments/"+string(expSnap.ID)+"/manifest.json"); err != nil {
			t.Fatal(err)
		}

		// Add an orphan data object.
		orphanID := history.NewID()
		orphanKey := "datasets/events/partitions/day=d9/segments/" + orphanID + "/data/data"
		if err := store.Put(ctx, orphanKey, strings.NewReader("{}\n")); err != nil {
			t.Fatal(err)
		}

		rep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events")
		if err != nil {
			t.Fatalf("VerifyDataset = %v", err)
		}
		if rep.Healthy() || rep.IndexComplete {
			t.Fatalf("expected unhealthy unmigrated report, got %+v", rep)
		}
		if !slices.Equal(rep.PreCanonical, []lode.SnapshotID{preSnap.ID}) {
			t.Errorf("PreCanonical = %v, want [%s]", rep.PreCanonical, preSnap.ID)
		}
		if len(rep.MissingReferences) < 2 {
			t.Errorf("MissingReferences = %v, want >= 2", rep.MissingReferences)
		}
		if !slices.Equal(rep.IncompleteExpiries, []lode.SnapshotID{expSnap.ID}) {
			t.Errorf("IncompleteExpiries = %v, want [%s]", rep.IncompleteExpiries, expSnap.ID)
		}
		if !slices.Equal(rep.OrphanObjects, []string{orphanKey}) {
			t.Errorf("OrphanObjects = %v, want [%s]", rep.OrphanObjects, orphanKey)
		}
	})

	t.Run("pending staged head and error sentinels", func(t *testing.T) {
		store := lode.NewMemory()
		faulty := testutil.NewFaultStore(store)
		faulty.SetPutError(errors.New("manifest lost"), "/manifest.json")
		ds, err := lode.Open(lode.Use(faulty)).Records(ctx, "events", lode.JSONL[lode.D]())
		if err != nil {
			t.Fatal(err)
		}
		if _, err := ds.Write(ctx, lode.R(lode.D{"a": 1}), nil); err == nil {
			t.Fatal("expected pending write failure")
		}

		rep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events")
		if err != nil {
			t.Fatalf("VerifyDataset(pending) = %v", err)
		}
		if rep.HeadState != inspect.HeadPendingRecoverable || len(rep.PendingStaged) != 1 || rep.Healthy() {
			t.Fatalf("pending report = %+v", rep)
		}

		if _, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](lode.NewMemory()), "absent"); !errors.Is(err, lode.ErrNotFound) {
			t.Errorf("absent VerifyDataset = %v, want ErrNotFound", err)
		}
		if _, err := inspect.VerifyDataset[lode.ObjectStore](ctx, nil, "events"); !errors.Is(err, lode.ErrInvalidArgument) {
			t.Errorf("nil factory = %v, want ErrInvalidArgument", err)
		}
		if _, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "../bad"); !errors.Is(err, lode.ErrInvalidArgument) {
			t.Errorf("bad ID = %v, want ErrInvalidArgument", err)
		}

		removedStore := lode.NewMemory()
		if err := lode.Open(lode.Use(removedStore)).RemoveDataset(ctx, "events"); err != nil {
			t.Fatal(err)
		}
		if _, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](removedStore), "events"); !errors.Is(err, lode.ErrRemoved) {
			t.Errorf("removed VerifyDataset = %v, want ErrRemoved", err)
		}
	})
}

func TestVerifyDataset_RejectsInvalidManifestObjects(t *testing.T) {
	t.Parallel()
	store := lode.NewMemory()
	snapID := history.NewID()
	if err := store.Put(t.Context(), "datasets/events/latest", strings.NewReader(snapID)); err != nil {
		t.Fatal(err)
	}
	canonKey := "datasets/events/snapshots/" + snapID + "/manifest.json"
	badManifest := fmt.Sprintf(`{"schema_name":"lode-manifest","format_version":"1.3.0","publication_protocol":"canonical-v1","dataset_id":"events","snapshot_id":%q,"created_at":"2026-11-28T00:00:00Z","metadata":{},"objects":[{"path":"","size_bytes":-1}],"row_count":1,"codec":"jsonl","compressor":"noop","partitioner":"noop"}`, snapID)
	if err := store.Put(t.Context(), canonKey, strings.NewReader(badManifest)); err != nil {
		t.Fatal(err)
	}
	rep, err := inspect.VerifyDataset(t.Context(), lode.Use[lode.ObjectStore](store), "events")
	if err != nil {
		t.Fatalf("VerifyDataset = %v", err)
	}
	if rep.Healthy() || len(rep.Issues) == 0 {
		t.Fatalf("expected invalid-manifest issue on bad object entry, got %+v", rep)
	}
}

func TestVerifyDataset_DetectsPostMigrationProtocolRegression(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	store := lode.NewMemory()
	ds, err := lode.Open(lode.Use(store)).Records(ctx, "events", lode.JSONL[lode.D](), lode.WithLayout(lode.Hive("day")))
	if err != nil {
		t.Fatal(err)
	}
	first, err := ds.Write(ctx, lode.R(lode.D{"day": "d1"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	second, err := ds.Write(ctx, lode.R(lode.D{"day": "d2"}), nil)
	if err != nil {
		t.Fatal(err)
	}
	downgradeCanonicalTo12(t, store, "datasets/events/segments/"+string(second.ID)+"/manifest.json")
	if err := store.Delete(ctx, "datasets/events/partitions/day=d2/segments/"+string(second.ID)+"/reference"); err != nil {
		t.Fatal(err)
	}
	_ = first

	rep, err := inspect.VerifyDataset(ctx, lode.Use[lode.ObjectStore](store), "events")
	if err != nil {
		t.Fatalf("VerifyDataset = %v", err)
	}
	if rep.Healthy() || rep.IndexComplete {
		t.Fatalf("expected unhealthy regressed report, got %+v", rep)
	}
	hasRegression := slices.ContainsFunc(rep.Issues, func(iss inspect.Issue) bool {
		return iss.Kind == "protocol-regression" && iss.SnapshotID == second.ID
	})
	if !hasRegression {
		t.Fatalf("Issues = %+v, want protocol-regression for %s", rep.Issues, second.ID)
	}
}

func downgradeToPreCanonical12(t *testing.T, store lode.Store, ds string, id lode.SnapshotID, part string) {
	t.Helper()
	canonKey := "datasets/" + ds + "/segments/" + string(id) + "/manifest.json"
	downgradeCanonicalTo12(t, store, canonKey)
	rc, err := store.Get(t.Context(), canonKey)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	if _, err := buf.ReadFrom(rc); err != nil {
		t.Fatal(err)
	}
	errs.DiscardClose(rc)
	partKey := "datasets/" + ds + "/partitions/" + part + "/segments/" + string(id) + "/manifest.json"
	if err := store.Put(t.Context(), partKey, bytes.NewReader(buf.Bytes())); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), canonKey); err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), "datasets/"+ds+"/partitions/"+part+"/segments/"+string(id)+"/reference"); err != nil {
		t.Fatal(err)
	}
}

func downgradeCanonicalTo12(t *testing.T, store lode.Store, key string) {
	t.Helper()
	rc, err := store.Get(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	var m lode.Manifest
	if err := json.NewDecoder(rc).Decode(&m); err != nil {
		t.Fatal(err)
	}
	errs.DiscardClose(rc)
	m.FormatVersion = "1.2.0"
	m.PublicationProtocol = ""
	m.PartitionIndex = ""
	raw, err := json.Marshal(&m)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.Delete(t.Context(), key); err != nil {
		t.Fatal(err)
	}
	if err := store.Put(t.Context(), key, bytes.NewReader(raw)); err != nil {
		t.Fatal(err)
	}
}
