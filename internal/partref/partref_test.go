package partref_test

import (
	"errors"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/partref"
	"github.com/pithecene/lode/internal/validate"
)

func TestReference_RoundTripAndValidation(t *testing.T) {
	t.Parallel()
	data, err := partref.EncodeReference("events", "1700000000000000000-0123456789abcdef", "day=2026-11-28/run_id=r1")
	if err != nil {
		t.Fatal(err)
	}
	got, err := partref.DecodeReference(data, "events", "1700000000000000000-0123456789abcdef", "day=2026-11-28/run_id=r1")
	if err != nil {
		t.Fatalf("DecodeReference = %v", err)
	}
	if got.Partition != "day=2026-11-28/run_id=r1" {
		t.Fatalf("Partition = %q", got.Partition)
	}
	if _, err := partref.DecodeReference(data, "other", "", ""); !errors.Is(err, validate.ErrManifestInvalid) {
		t.Fatalf("wrong dataset = %v, want ErrManifestInvalid", err)
	}
	if _, err := partref.DecodeReference(data, "events", "wrong", ""); !errors.Is(err, validate.ErrManifestInvalid) {
		t.Fatalf("wrong snapshot = %v, want ErrManifestInvalid", err)
	}
	if _, err := partref.DecodeReference(data, "events", "1700000000000000000-0123456789abcdef", "day=other"); !errors.Is(err, validate.ErrManifestInvalid) {
		t.Fatalf("wrong partition = %v, want ErrManifestInvalid", err)
	}
}

func TestIndexCompleteAndAborted_RoundTrip(t *testing.T) {
	t.Parallel()
	now := time.Date(2026, 11, 28, 12, 0, 0, 0, time.UTC)

	icBytes, err := partref.EncodeIndexComplete("events", "index-first-v1", "snap-1", now)
	if err != nil {
		t.Fatal(err)
	}
	ic, err := partref.DecodeIndexComplete(icBytes, "events")
	if err != nil || ic.ThroughSnapshotID != "snap-1" {
		t.Fatalf("DecodeIndexComplete = %+v, %v", ic, err)
	}
	if _, err := partref.DecodeIndexComplete(icBytes, "wrong"); !errors.Is(err, validate.ErrManifestInvalid) {
		t.Fatalf("DecodeIndexComplete(wrong) = %v, want ErrManifestInvalid", err)
	}

	abBytes, err := partref.EncodeAbortedCommit("events", "snap-2", now)
	if err != nil {
		t.Fatal(err)
	}
	ab, err := partref.DecodeAbortedCommit(abBytes, "events", "snap-2")
	if err != nil || ab.SnapshotID != "snap-2" {
		t.Fatalf("DecodeAbortedCommit = %+v, %v", ab, err)
	}
	if _, err := partref.DecodeAbortedCommit(abBytes, "events", "wrong"); !errors.Is(err, validate.ErrManifestInvalid) {
		t.Fatalf("DecodeAbortedCommit(wrong) = %v, want ErrManifestInvalid", err)
	}
}
