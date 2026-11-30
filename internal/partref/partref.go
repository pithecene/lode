// Package partref encodes and validates partition reference, index-completeness,
// and commit-abort metadata records shared across Lode's storage engine,
// inspection, and maintenance packages.
package partref

import (
	"encoding/json"
	"fmt"
	"time"

	"github.com/pithecene/lode/internal/validate"
)

const (
	// ReferenceSchemaName identifies a partition membership reference object.
	ReferenceSchemaName = "lode-partition-ref"
	// ReferenceFormatVersion is the wire format version for Reference.
	ReferenceFormatVersion = "1.0.0"

	// IndexCompleteSchemaName identifies a dataset-wide index completeness marker.
	IndexCompleteSchemaName = "lode-index-complete"
	// IndexCompleteFormatVersion is the wire format version for IndexComplete.
	IndexCompleteFormatVersion = "1.0.0"

	// AbortedSchemaName identifies a sweep commit-abort fence record.
	AbortedSchemaName = "lode-commit-aborted"
	// AbortedFormatVersion is the wire format version for AbortedCommit.
	AbortedFormatVersion = "1.0.0"
)

// Reference records immutable pre-CAS membership of a snapshot in a partition.
type Reference struct {
	SchemaName    string `json:"schema_name"`
	FormatVersion string `json:"format_version"`
	DatasetID     string `json:"dataset_id"`
	SnapshotID    string `json:"snapshot_id"`
	Partition     string `json:"partition"`
}

// EncodeReference serializes a validated Reference deterministically.
func EncodeReference(datasetID, snapshotID, partition string) ([]byte, error) {
	ref := Reference{
		SchemaName:    ReferenceSchemaName,
		FormatVersion: ReferenceFormatVersion,
		DatasetID:     datasetID,
		SnapshotID:    snapshotID,
		Partition:     partition,
	}
	if err := ValidateReference(ref, datasetID, snapshotID, partition); err != nil {
		return nil, err
	}
	data, err := json.Marshal(ref)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to marshal partition reference: %w", err)
	}
	return data, nil
}

// DecodeReference parses and validates a Reference against expected coordinates.
func DecodeReference(data []byte, wantDataset, wantSnapshot, wantPartition string) (Reference, error) {
	var ref Reference
	if err := json.Unmarshal(data, &ref); err != nil {
		return Reference{}, fmt.Errorf("lode: failed to decode partition reference: %w", err)
	}
	if err := ValidateReference(ref, wantDataset, wantSnapshot, wantPartition); err != nil {
		return Reference{}, err
	}
	return ref, nil
}

func headerChecks(schema, wantSchema, version, wantVersion, datasetID, wantDataset string) []validate.Check {
	return []validate.Check{
		{Invalid: schema != wantSchema, Field: "schema_name", Message: fmt.Sprintf("got %q, want %q", schema, wantSchema)},
		{Invalid: version != wantVersion, Field: "format_version", Message: fmt.Sprintf("got %q, want %q", version, wantVersion)},
		{Invalid: datasetID == "", Field: "dataset_id", Message: "is required"},
		{Invalid: wantDataset != "" && datasetID != wantDataset, Field: "dataset_id", Message: fmt.Sprintf("got %q, want %q", datasetID, wantDataset)},
	}
}

// ValidateReference validates ref's schema, version, and expected coordinates.
func ValidateReference(ref Reference, wantDataset, wantSnapshot, wantPartition string) error {
	checks := append(headerChecks(ref.SchemaName, ReferenceSchemaName, ref.FormatVersion, ReferenceFormatVersion, ref.DatasetID, wantDataset),
		validate.Check{Invalid: ref.SnapshotID == "", Field: "snapshot_id", Message: "is required"},
		validate.Check{Invalid: wantSnapshot != "" && ref.SnapshotID != wantSnapshot, Field: "snapshot_id", Message: fmt.Sprintf("got %q, want %q", ref.SnapshotID, wantSnapshot)},
		validate.Check{Invalid: ref.Partition == "", Field: "partition", Message: "is required"},
		validate.Check{Invalid: wantPartition != "" && ref.Partition != wantPartition, Field: "partition", Message: fmt.Sprintf("got %q, want %q", ref.Partition, wantPartition)},
	)
	return validate.FirstInvalid(checks)
}

// IndexComplete records that every committed snapshot of a Hive dataset has
// complete pre-CAS partition references and a canonical manifest.
type IndexComplete struct {
	SchemaName          string    `json:"schema_name"`
	FormatVersion       string    `json:"format_version"`
	DatasetID           string    `json:"dataset_id"`
	PublicationProtocol string    `json:"publication_protocol"`
	ActivatedAt         time.Time `json:"activated_at"`
	ThroughSnapshotID   string    `json:"through_snapshot_id,omitempty"`
}

// EncodeIndexComplete serializes a validated IndexComplete marker.
func EncodeIndexComplete(datasetID, protocol, throughSnapshotID string, at time.Time) ([]byte, error) {
	marker := IndexComplete{
		SchemaName:          IndexCompleteSchemaName,
		FormatVersion:       IndexCompleteFormatVersion,
		DatasetID:           datasetID,
		PublicationProtocol: protocol,
		ActivatedAt:         at.UTC(),
		ThroughSnapshotID:   throughSnapshotID,
	}
	if err := ValidateIndexComplete(marker, datasetID); err != nil {
		return nil, err
	}
	data, err := json.Marshal(marker)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to marshal index-complete marker: %w", err)
	}
	return data, nil
}

// DecodeIndexComplete parses and validates an IndexComplete marker.
func DecodeIndexComplete(data []byte, wantDataset string) (IndexComplete, error) {
	var marker IndexComplete
	if err := json.Unmarshal(data, &marker); err != nil {
		return IndexComplete{}, fmt.Errorf("lode: failed to decode index-complete marker: %w", err)
	}
	if err := ValidateIndexComplete(marker, wantDataset); err != nil {
		return IndexComplete{}, err
	}
	return marker, nil
}

// ValidateIndexComplete validates an IndexComplete marker.
func ValidateIndexComplete(marker IndexComplete, wantDataset string) error {
	checks := append(headerChecks(marker.SchemaName, IndexCompleteSchemaName, marker.FormatVersion, IndexCompleteFormatVersion, marker.DatasetID, wantDataset),
		validate.Check{Invalid: marker.PublicationProtocol == "", Field: "publication_protocol", Message: "is required"},
		validate.Check{Invalid: marker.ActivatedAt.IsZero(), Field: "activated_at", Message: "is required"},
	)
	return validate.FirstInvalid(checks)
}

// AbortedCommit fences an uncommitted snapshot past Sweep's grace period so a
// stalled writer cannot publish its canonical manifest after reclamation.
type AbortedCommit struct {
	SchemaName    string    `json:"schema_name"`
	FormatVersion string    `json:"format_version"`
	DatasetID     string    `json:"dataset_id"`
	SnapshotID    string    `json:"snapshot_id"`
	AbortedAt     time.Time `json:"aborted_at"`
}

// EncodeAbortedCommit serializes a validated AbortedCommit fence record.
func EncodeAbortedCommit(datasetID, snapshotID string, at time.Time) ([]byte, error) {
	rec := AbortedCommit{
		SchemaName:    AbortedSchemaName,
		FormatVersion: AbortedFormatVersion,
		DatasetID:     datasetID,
		SnapshotID:    snapshotID,
		AbortedAt:     at.UTC(),
	}
	if err := ValidateAbortedCommit(rec, datasetID, snapshotID); err != nil {
		return nil, err
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return nil, fmt.Errorf("lode: failed to marshal commit-aborted marker: %w", err)
	}
	return data, nil
}

// DecodeAbortedCommit parses and validates an AbortedCommit fence record.
func DecodeAbortedCommit(data []byte, wantDataset, wantSnapshot string) (AbortedCommit, error) {
	var rec AbortedCommit
	if err := json.Unmarshal(data, &rec); err != nil {
		return AbortedCommit{}, fmt.Errorf("lode: failed to decode commit-aborted marker: %w", err)
	}
	if err := ValidateAbortedCommit(rec, wantDataset, wantSnapshot); err != nil {
		return AbortedCommit{}, err
	}
	return rec, nil
}

// ValidateAbortedCommit validates an AbortedCommit fence record.
func ValidateAbortedCommit(rec AbortedCommit, wantDataset, wantSnapshot string) error {
	checks := append(headerChecks(rec.SchemaName, AbortedSchemaName, rec.FormatVersion, AbortedFormatVersion, rec.DatasetID, wantDataset),
		validate.Check{Invalid: rec.SnapshotID == "", Field: "snapshot_id", Message: "is required"},
		validate.Check{Invalid: wantSnapshot != "" && rec.SnapshotID != wantSnapshot, Field: "snapshot_id", Message: fmt.Sprintf("got %q, want %q", rec.SnapshotID, wantSnapshot)},
		validate.Check{Invalid: rec.AbortedAt.IsZero(), Field: "aborted_at", Message: "is required"},
	)
	return validate.FirstInvalid(checks)
}
