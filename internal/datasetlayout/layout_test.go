package datasetlayout_test

import (
	"testing"

	"github.com/pithecene/lode/internal/datasetlayout"
)

func TestGrammar_RoundTripAndOwnership(t *testing.T) {
	t.Parallel()
	snap := "1795907295856102000-4cd9908f229f6c27"

	hive := datasetlayout.NewGrammar(false, true)
	canon := hive.ManifestPath("events", snap)
	ref := hive.ReferencePathInPartition("events", snap, "day=2026-11-28/run_id=r1")
	data := hive.DataFilePath("events", snap, "day=2026-11-28/run_id=r1", "data")

	if sp, ok := hive.Parse(canon); !ok || sp.Kind != datasetlayout.ManifestLeaf || sp.Partition != "" || sp.Snapshot != snap {
		t.Fatalf("Parse(canon) = %+v, %v", sp, ok)
	}
	if sp, ok := hive.Parse(ref); !ok || sp.Kind != datasetlayout.ReferenceLeaf || sp.Partition != "day=2026-11-28/run_id=r1" {
		t.Fatalf("Parse(ref) = %+v, %v", sp, ok)
	}
	if sp, ok := hive.Parse(data); !ok || sp.Kind != datasetlayout.DataLeaf || !hive.IsObjectOf("events", snap, datasetlayout.DataLeaf, data) {
		t.Fatalf("Parse(data) = %+v, %v", sp, ok)
	}

	for _, owned := range []string{
		canon,
		ref,
		data,
		hive.LatestPointerPath("events"),
		hive.IndexCompletePath("events"),
		hive.StagedAttemptPath("events", snap, 0),
		hive.AbortedPath("events", snap),
		hive.TombstonePath("events", snap),
	} {
		if !hive.OwnsObject("events", owned) {
			t.Errorf("OwnsObject(%q) = false, want true", owned)
		}
	}
	if got := datasetlayout.StagedAttemptID(hive.StagedAttemptPath("events", snap, 2), hive.StagedPrefix("events")); got != snap {
		t.Errorf("StagedAttemptID = %q, want %q", got, snap)
	}
}
