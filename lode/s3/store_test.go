package s3

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"crypto/md5" //nolint:gosec // S3 names a single-part object by its MD5

	"github.com/pithecene/lode/internal/errs"

	"github.com/aws/aws-sdk-go-v2/aws"
	s3api "github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"

	"github.com/pithecene/lode/lode"

	"github.com/go-openapi/testify/v2/assert"
)

// -----------------------------------------------------------------------------
// Unit tests for S3 store
// These use the mock client and don't require real S3/LocalStack/MinIO.
// -----------------------------------------------------------------------------

func TestNew(t *testing.T) {
	t.Parallel()
	t.Run("requires client", func(t *testing.T) {
		_, err := New(nil, "test")
		if !errors.Is(err, lode.ErrInvalidArgument) || !strings.HasPrefix(err.Error(), "s3: ") {
			t.Errorf("got %v, want s3-prefixed ErrInvalidArgument for nil client", err)
		}

		var nilClient *MockS3Client
		_, err = New(nilClient, "test")
		if !errors.Is(err, lode.ErrInvalidArgument) || !strings.HasPrefix(err.Error(), "s3: ") {
			t.Errorf("got %v, want s3-prefixed ErrInvalidArgument for typed-nil client", err)
		}
	})

	t.Run("requires bucket", func(t *testing.T) {
		_, err := New(NewMockS3Client(), "")
		if !errors.Is(err, lode.ErrInvalidArgument) || !strings.HasPrefix(err.Error(), "s3: ") {
			t.Errorf("got %v, want s3-prefixed ErrInvalidArgument for empty bucket", err)
		}
	})

	t.Run("rejects nil option", func(t *testing.T) {
		_, err := New(NewMockS3Client(), "test", nil)
		if !errors.Is(err, lode.ErrInvalidArgument) || !strings.HasPrefix(err.Error(), "s3: ") {
			t.Errorf("got %v, want s3-prefixed ErrInvalidArgument for nil option", err)
		}
	})

	t.Run("valid construction", func(t *testing.T) {
		store, err := New(NewMockS3Client(), "test")
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		if store.bucket != "test" {
			t.Errorf("bucket = %q, want %q", store.bucket, "test")
		}
	})
}

func TestBucket(t *testing.T) {
	t.Parallel()
	t.Run("creates RangeStore and PrefixLister", func(t *testing.T) {
		store, err := Bucket(NewMockS3Client(), "test")()
		if err != nil {
			t.Fatalf("Bucket factory failed: %v", err)
		}
		if _, ok := store.(lode.PrefixLister); !ok {
			t.Fatal("expected S3 store to implement lode.PrefixLister")
		}
	})

	t.Run("defers validation errors until root opens", func(t *testing.T) {
		cases := []struct {
			name    string
			factory lode.Factory[lode.RangeStore]
		}{
			{"nil client", Bucket(nil, "test")},
			{"empty bucket", Bucket(NewMockS3Client(), "")},
			{"nil option", Bucket(NewMockS3Client(), "test", nil)},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				_, err := lode.Open(tc.factory).ListDatasets(t.Context(), lode.DatasetListOptions{})
				if !errors.Is(err, lode.ErrInvalidArgument) || !strings.Contains(err.Error(), "s3: ") {
					t.Errorf("got %v, want wrapped s3 ErrInvalidArgument", err)
				}
			})
		}
	})

	t.Run("composes with lode.Prefixed", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		store, err := lode.Prefixed(Bucket(mock, "warehouse"), "env/prod")()
		if err != nil {
			t.Fatalf("Prefixed(Bucket) failed: %v", err)
		}
		if err := store.Put(ctx, "datasets/events/latest", bytes.NewReader([]byte("s1"))); err != nil {
			t.Fatalf("Put failed: %v", err)
		}
		mock.mu.RLock()
		_, hasRaw := mock.objects["env/prod/datasets/events/latest"]
		mock.mu.RUnlock()
		if !hasRaw {
			t.Fatal("expected object under env/prod/ prefix in underlying bucket")
		}
		lister, ok := store.(lode.PrefixLister)
		if !ok {
			t.Fatal("expected Prefixed(Bucket) store to preserve PrefixLister")
		}
		got, err := lister.ListPrefixes(ctx, "datasets/")
		if err != nil {
			t.Fatalf("ListPrefixes failed: %v", err)
		}
		if !slices.Equal(got, []string{"datasets/events/"}) {
			t.Errorf("ListPrefixes = %v, want [datasets/events/]", got)
		}
	})
}

// -----------------------------------------------------------------------------
// Put tests
// -----------------------------------------------------------------------------

func TestStore_Put(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		err := store.Put(ctx, "test/file.txt", bytes.NewReader([]byte("hello")))
		if err != nil {
			t.Fatalf("Put failed: %v", err)
		}
	})

	t.Run("err path exists", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		// First write should succeed
		err := store.Put(ctx, "test/file.txt", bytes.NewReader([]byte("hello")))
		if err != nil {
			t.Fatalf("first Put failed: %v", err)
		}

		// Second write to same path should return ErrPathExists
		err = store.Put(ctx, "test/file.txt", bytes.NewReader([]byte("world")))
		if !errors.Is(err, lode.ErrPathExists) {
			t.Errorf("expected ErrPathExists, got: %v", err)
		}
	})

	t.Run("err invalid path empty", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		err := store.Put(ctx, "", bytes.NewReader([]byte("hello")))
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for empty path, got: %v", err)
		}
	})

	t.Run("err invalid path escaping", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		tests := []string{
			"..",
			"../foo",
			"foo/../..",
			"foo/../../bar",
		}

		for _, path := range tests {
			err := store.Put(ctx, path, bytes.NewReader([]byte("hello")))
			if !errors.Is(err, lode.ErrInvalidPath) {
				t.Errorf("path %q: expected ErrInvalidPath, got: %v", path, err)
			}
		}
	})

	t.Run("temp file cleanup on success", func(t *testing.T) {
		tracker := newTempFileTracker(t.TempDir())

		ctx := t.Context()
		store, err := New(NewMockS3Client(), "test")
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		store.createTemp = tracker.createTemp

		// Perform successful Put
		err = store.Put(ctx, "test.txt", bytes.NewReader([]byte("hello")))
		if err != nil {
			t.Fatalf("Put failed: %v", err)
		}

		// Verify all tracked temp files were cleaned up
		if tracker.count.Load() == 0 {
			t.Error("expected at least one temp file to be created")
		}
		tracker.assertAllCleaned(t)
	})

	t.Run("temp file cleanup on failure", func(t *testing.T) {
		tracker := newTempFileTracker(t.TempDir())

		ctx := t.Context()
		mock := NewMockS3Client()
		store, err := New(mock, "test")
		if err != nil {
			t.Fatalf("New failed: %v", err)
		}
		store.createTemp = tracker.createTemp

		// First Put succeeds
		mustPut(t, store, "existing.txt", []byte("first"))

		// Second Put fails with ErrPathExists
		errs.IgnoreError(store.Put(ctx, "existing.txt", bytes.NewReader([]byte("second"))))

		// Verify all tracked temp files were cleaned up (including both Put calls)
		if tracker.count.Load() < 2 {
			t.Errorf("expected at least 2 temp files created, got %d", tracker.count.Load())
		}
		tracker.assertAllCleaned(t)
	})
}

// -----------------------------------------------------------------------------
// Put routing decision tests (per CONTRACT_STORAGE.md)
//
// Production threshold: maxAtomicPutSz = 5GB
// - size ≤ 5GB: atomic path (PutObject with If-None-Match)
// - size > 5GB: multipart path (preflight HeadObject + multipart upload)
//
// These tests verify the pure routing function with synthetic sizes,
// avoiding the need for 5GB test files.
// -----------------------------------------------------------------------------

func TestStore_PutAtomic(t *testing.T) {
	t.Parallel()
	t.Run("should use atomic path", func(t *testing.T) {
		tests := []struct {
			name     string
			size     int64
			expected bool
		}{
			{"zero bytes", 0, true},
			{"1 byte", 1, true},
			{"1 MB", 1 * 1024 * 1024, true},
			{"1 GB", 1 * 1024 * 1024 * 1024, true},
			{"5 GB - 1", maxAtomicPutSz - 1, true},
			{"exactly 5 GB", maxAtomicPutSz, true},
			{"5 GB + 1", maxAtomicPutSz + 1, false},
			{"10 GB", 10 * 1024 * 1024 * 1024, false},
			{"5 TB", maxObjectSize, false},
		}

		for _, tt := range tests {
			t.Run(tt.name, func(t *testing.T) {
				got := shouldUseAtomicPath(tt.size)
				if got != tt.expected {
					t.Errorf("shouldUseAtomicPath(%d) = %v, want %v", tt.size, got, tt.expected)
				}
			})
		}
	})

	t.Run("put atomic from file success", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Create a small temp file
		data := []byte("hello atomic path")
		tmpFile, err := os.CreateTemp(t.TempDir(), "test-*")
		if err != nil {
			t.Fatalf("failed to create temp file: %v", err)
		}
		defer errs.DiscardClose(tmpFile)

		if _, err := tmpFile.Write(data); err != nil {
			t.Fatalf("failed to write temp file: %v", err)
		}
		if _, err := tmpFile.Seek(0, 0); err != nil {
			t.Fatalf("failed to seek temp file: %v", err)
		}

		// Call internal atomic path directly
		sum := md5.Sum(data) //nolint:gosec // the payload's MD5, as S3 names a single-part object
		err = store.putAtomicFromFile(ctx, "atomic-test.txt", tmpFile, int64(len(data)), hex.EncodeToString(sum[:]))
		if err != nil {
			t.Fatalf("putAtomicFromFile failed: %v", err)
		}

		// Verify PutObject was called with If-None-Match
		mock.mu.RLock()
		putCalls := mock.PutObjectCalls
		stored := mock.objects["atomic-test.txt"]
		mock.mu.RUnlock()

		if putCalls != 1 {
			t.Errorf("expected 1 PutObject call, got %d", putCalls)
		}
		if !bytes.Equal(data, stored) {
			t.Error("stored data does not match original")
		}
	})

	t.Run("put atomic duplicate returns err path exists", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		// Small file uses atomic path with If-None-Match
		data := []byte("hello")

		// First write should succeed
		err := store.Put(ctx, "atomic-dup.txt", bytes.NewReader(data))
		if err != nil {
			t.Fatalf("first Put failed: %v", err)
		}

		// A second write of other bytes meets another writer's object and
		// returns ErrPathExists (atomic detection via PreconditionFailed).
		err = store.Put(ctx, "atomic-dup.txt", bytes.NewReader([]byte("other")))
		if !errors.Is(err, lode.ErrPathExists) {
			t.Errorf("expected ErrPathExists, got: %v", err)
		}
		// A second write of the same bytes is the path's own payload, which
		// the store accepts (CONTRACT_STORAGE §Put).
		if err := store.Put(ctx, "atomic-dup.txt", bytes.NewReader(data)); err != nil {
			t.Errorf("a write of the stored bytes should succeed, got: %v", err)
		}
	})

	t.Run("S3 limits are correct", func(t *testing.T) {
		// Verify S3 limits are correctly defined per AWS documentation
		if minPartSize != 5*1024*1024 {
			t.Errorf("minPartSize should be 5MB, got %d", minPartSize)
		}
		if maxPartSize != 5*1024*1024*1024 {
			t.Errorf("maxPartSize should be 5GB, got %d", maxPartSize)
		}
		if maxParts != 10000 {
			t.Errorf("maxParts should be 10000, got %d", maxParts)
		}
		// S3's max object size is 5TB (service limit, not computed from parts)
		const fiveTB = int64(5) * 1024 * 1024 * 1024 * 1024
		if maxObjectSize != fiveTB {
			t.Errorf("maxObjectSize should be %d (5TB), got %d", fiveTB, maxObjectSize)
		}
		if maxAtomicPutSz != 5*1024*1024*1024 {
			t.Errorf("maxAtomicPutSz should be 5GB, got %d", maxAtomicPutSz)
		}
	})

	t.Run("put adaptive part sizing", func(t *testing.T) {
		// Test that part size calculation works correctly for large objects.
		// We can't actually create 50GB+ files, but we can verify the math.

		// For size <= 50GB (minPartSize * maxParts), partSize = minPartSize
		size50GB := int64(minPartSize) * maxParts
		expectedPartSize := int64(minPartSize)
		if size50GB/expectedPartSize > maxParts {
			t.Errorf("50GB with 5MB parts would exceed maxParts")
		}

		// For size = 100GB, need larger parts
		size100GB := int64(100) * 1024 * 1024 * 1024
		neededPartSize := (size100GB + maxParts - 1) / maxParts // ceil division
		numParts := (size100GB + neededPartSize - 1) / neededPartSize
		if numParts > maxParts {
			t.Errorf("100GB adaptive sizing would use %d parts (max %d)", numParts, maxParts)
		}
		if neededPartSize < minPartSize {
			t.Errorf("100GB part size %d is below minimum %d", neededPartSize, minPartSize)
		}
	})
}

// -----------------------------------------------------------------------------
// Internal path tests - verify atomic and multipart paths work correctly
// by calling internal methods directly with small test data.
// -----------------------------------------------------------------------------

func TestStore_PutMultipartFromFile(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Create a small temp file (multipart works with any size when called directly)
		data := make([]byte, 10*1024*1024) // 10MB - enough for 2 parts
		for i := range data {
			data[i] = byte(i % 256)
		}

		tmpFile, err := os.CreateTemp(t.TempDir(), "test-*")
		if err != nil {
			t.Fatalf("failed to create temp file: %v", err)
		}
		defer errs.DiscardClose(tmpFile)

		if _, err := tmpFile.Write(data); err != nil {
			t.Fatalf("failed to write temp file: %v", err)
		}
		if _, err := tmpFile.Seek(0, 0); err != nil {
			t.Fatalf("failed to seek temp file: %v", err)
		}

		// Call internal multipart path directly
		err = store.putMultipartFromFile(ctx, "multipart-test.bin", tmpFile, int64(len(data)))
		if err != nil {
			t.Fatalf("putMultipartFromFile failed: %v", err)
		}

		// Verify multipart upload was used
		mock.mu.RLock()
		createCalls := mock.CreateMultipartUploadCalls
		putCalls := mock.PutObjectCalls
		stored := mock.objects["multipart-test.bin"]
		mock.mu.RUnlock()

		if createCalls != 1 {
			t.Errorf("expected 1 CreateMultipartUpload call, got %d", createCalls)
		}
		if putCalls != 0 {
			t.Errorf("expected 0 PutObject calls (multipart path), got %d", putCalls)
		}
		if !bytes.Equal(data, stored) {
			t.Error("stored data does not match original")
		}
	})

	t.Run("pre existing returns err path exists", func(t *testing.T) {
		// Test multipart preflight detection by calling internal method directly
		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Pre-create an object via atomic path
		data := []byte("existing data")
		err := store.Put(ctx, "existing.bin", bytes.NewReader(data))
		if err != nil {
			t.Fatalf("first Put failed: %v", err)
		}

		// Now try multipart to same path - should fail at preflight
		tmpFile, _ := os.CreateTemp(t.TempDir(), "test-*")
		defer errs.DiscardClose(tmpFile)
		writeAndRewind(t, tmpFile, []byte("new data"))

		err = store.putMultipartFromFile(ctx, "existing.bin", tmpFile, 8)
		if !errors.Is(err, lode.ErrPathExists) {
			t.Errorf("expected ErrPathExists from preflight check, got: %v", err)
		}

		// Verify no multipart upload was started (failed at preflight HeadObject)
		mock.mu.RLock()
		multipartCalls := mock.CreateMultipartUploadCalls
		mock.mu.RUnlock()

		if multipartCalls != 0 {
			t.Errorf("expected 0 CreateMultipartUpload calls (should fail at preflight), got %d", multipartCalls)
		}
	})

	t.Run("content integrity", func(t *testing.T) {
		// Test multipart content integrity by calling internal method directly
		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Create data with known pattern (6MB = 2 parts)
		size := 6 * 1024 * 1024
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i % 256)
		}

		tmpFile, _ := os.CreateTemp(t.TempDir(), "test-*")
		defer errs.DiscardClose(tmpFile)
		writeAndRewind(t, tmpFile, data)

		err := store.putMultipartFromFile(ctx, "large-file.bin", tmpFile, int64(size))
		if err != nil {
			t.Fatalf("putMultipartFromFile failed: %v", err)
		}

		// Verify the data was stored correctly
		rc, err := store.Get(ctx, "large-file.bin")
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		defer errs.DiscardClose(rc)

		retrieved, err := io.ReadAll(rc)
		if err != nil {
			t.Fatalf("ReadAll failed: %v", err)
		}

		if len(retrieved) != size {
			t.Errorf("expected %d bytes, got %d", size, len(retrieved))
		}

		if !bytes.Equal(data, retrieved) {
			t.Error("retrieved data does not match original")
		}
	})

	t.Run("failure triggers abort", func(t *testing.T) {
		// Verify that when multipart upload fails, AbortMultipartUpload is called.
		// This tests the actual abort path by calling internal method directly.

		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Configure mock to fail on second part upload (first part succeeds, then fails)
		mock.UploadPartFailOnCall = 2

		// Create data that requires multiple parts (11MB = 3 parts with 5MB part size)
		size := 11 * 1024 * 1024
		data := make([]byte, size)

		tmpFile, _ := os.CreateTemp(t.TempDir(), "test-*")
		defer errs.DiscardClose(tmpFile)
		writeAndRewind(t, tmpFile, data)

		// Call multipart path directly - should fail due to simulated UploadPart failure
		err := store.putMultipartFromFile(ctx, "will-fail.bin", tmpFile, int64(size))
		if err == nil {
			t.Fatal("expected putMultipartFromFile to fail due to simulated UploadPart error")
		}

		// Verify abort was called
		mock.mu.RLock()
		abortCalls := mock.AbortMultipartUploadCalls
		createCalls := mock.CreateMultipartUploadCalls
		numUploads := len(mock.uploads)
		mock.mu.RUnlock()

		if createCalls != 1 {
			t.Errorf("expected 1 CreateMultipartUpload call, got %d", createCalls)
		}
		if abortCalls != 1 {
			t.Errorf("expected 1 AbortMultipartUpload call (cleanup), got %d", abortCalls)
		}
		if numUploads != 0 {
			t.Errorf("expected 0 in-progress uploads after abort, got %d", numUploads)
		}

		// Verify object was not created
		mock.mu.RLock()
		_, exists := mock.objects["will-fail.bin"]
		mock.mu.RUnlock()
		if exists {
			t.Error("object should not exist after failed upload")
		}
	})

	t.Run("multipart conditional completion", func(t *testing.T) {
		// Assert: maxAtomicPutSz is 5GB (the documented threshold)
		const expectedThreshold = 5 * 1024 * 1024 * 1024
		if maxAtomicPutSz != expectedThreshold {
			t.Fatalf("maxAtomicPutSz should be %d (5GB), got %d", expectedThreshold, maxAtomicPutSz)
		}

		// Assert: Atomic path uses If-None-Match (atomic)
		// Verified by TestStore_Put_Atomic_Duplicate_ReturnsErrPathExists

		// Assert: Multipart path uses preflight + If-None-Match on completion
		// Verified by TestStore_PutMultipartFromFile_PreExisting_ReturnsErrPathExists
		// and TestStore_PutMultipartFromFile_ConditionalCompletion_ReturnsErrPathExists

		t.Log("Both atomic and multipart paths now use If-None-Match for atomic no-overwrite.")
		t.Log("Preflight check is an optimization to fail fast before uploading parts.")
	})

	// TestStore_PutMultipartFromFile_ConditionalCompletion_ReturnsErrPathExists verifies
	// that even if preflight check passes, a concurrent write is detected at completion.
	// This uses a custom mock that injects the race condition deterministically.
	t.Run("conditional completion returns err path exists", func(t *testing.T) {
		ctx := t.Context()

		// Create a racing mock that injects object just before CompleteMultipartUpload is checked
		mock := &racingMockS3Client{MockS3Client: NewMockS3Client()}
		store, _ := New(mock, "test")

		// Create temp file
		tmpFile, err := os.CreateTemp("", "multipart-cond-*")
		if err != nil {
			t.Fatal(err)
		}
		defer func() { errs.IgnoreError(os.Remove(tmpFile.Name())) }()
		defer errs.DiscardClose(tmpFile)

		// Write data
		data := []byte("test multipart conditional completion")
		if _, err := tmpFile.Write(data); err != nil {
			t.Fatal(err)
		}
		if _, err := tmpFile.Seek(0, 0); err != nil {
			t.Fatal(err)
		}

		const testKey = "conditional-race.txt"
		mock.raceKey = testKey

		// Call putMultipartFromFile - the racing mock will inject the object
		// after all parts are uploaded but before completion is checked
		err = store.putMultipartFromFile(ctx, testKey, tmpFile, int64(len(data)))

		if err == nil {
			t.Fatal("expected error when completing multipart upload on concurrently-created key")
		}

		// Should get ErrPathExists (translated from PreconditionFailed)
		if !errors.Is(err, lode.ErrPathExists) {
			t.Errorf("expected ErrPathExists, got: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// Put duplicate behavior tests (per CONTRACT_STORAGE.md)
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Put multipart content integrity test
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Multipart abort cleanup test
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Temp file cleanup tests
//
// These tests use dependency injection via the createTemp field to track
// temp file creation and verify deterministic cleanup. This approach is
// platform-independent (no TMPDIR/TMP/TEMP variance).
// -----------------------------------------------------------------------------

// tempFileTracker creates a test-owned temp file factory that tracks created files.
// Safe for concurrent use.
type tempFileTracker struct {
	dir     string
	mu      sync.Mutex
	created []string
	count   atomic.Int32
}

// newTempFileTracker returns a tracker that creates temp files in dir.
func newTempFileTracker(dir string) *tempFileTracker {
	return &tempFileTracker{dir: dir}
}

// createTemp implements the temp file factory interface for Store.
func (tr *tempFileTracker) createTemp() (*os.File, error) {
	f, err := os.CreateTemp(tr.dir, "lode-s3-*")
	if err != nil {
		return nil, err
	}
	tr.mu.Lock()
	tr.created = append(tr.created, f.Name())
	tr.mu.Unlock()
	tr.count.Add(1)
	return f, nil
}

// assertAllCleaned verifies all tracked temp files have been removed.
func (tr *tempFileTracker) assertAllCleaned(t *testing.T) {
	t.Helper()
	for _, path := range tr.created {
		if _, err := os.Stat(path); err == nil {
			t.Errorf("temp file leak: %s still exists", filepath.Base(path))
		}
	}
}

// -----------------------------------------------------------------------------
// S3 limit validation tests
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Multipart conditional completion test
//
// This test verifies that multipart uploads use conditional completion
// (If-None-Match) to provide atomic no-overwrite guarantees.
// -----------------------------------------------------------------------------

// -----------------------------------------------------------------------------
// Get tests
// -----------------------------------------------------------------------------

func TestStore_Get(t *testing.T) {
	t.Parallel()
	t.Run("success", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("hello world")
		mustPut(t, store, "test.txt", content)

		rc, err := store.Get(ctx, "test.txt")
		if err != nil {
			t.Fatalf("Get failed: %v", err)
		}
		defer errs.DiscardClose(rc)

		data, _ := io.ReadAll(rc)
		if string(data) != string(content) {
			t.Errorf("expected %q, got %q", string(content), string(data))
		}
	})

	assertMissingAndEmptyKeyErrors(t, "err not found", func(st *Store, k string) error { _, err := st.Get(t.Context(), k); return err })
}

// -----------------------------------------------------------------------------
// Exists tests
// -----------------------------------------------------------------------------

func TestStore_Exists(t *testing.T) {
	t.Parallel()
	t.Run("true", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		mustPut(t, store, "test.txt", []byte("hello"))

		exists, err := store.Exists(ctx, "test.txt")
		if err != nil {
			t.Fatalf("Exists failed: %v", err)
		}
		if !exists {
			t.Error("expected exists=true")
		}
	})

	t.Run("false", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		exists, err := store.Exists(ctx, "nonexistent.txt")
		if err != nil {
			t.Fatalf("Exists failed: %v", err)
		}
		if exists {
			t.Error("expected exists=false")
		}
	})

	t.Run("err invalid path", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.Exists(ctx, "")
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath, got: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// Delete tests
// -----------------------------------------------------------------------------

func TestStore_Delete(t *testing.T) {
	t.Parallel()
	t.Run("exists", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		mustPut(t, store, "test.txt", []byte("hello"))

		err := store.Delete(ctx, "test.txt")
		if err != nil {
			t.Fatalf("Delete failed: %v", err)
		}

		exists, _ := store.Exists(ctx, "test.txt")
		if exists {
			t.Error("file should not exist after delete")
		}
	})

	t.Run("not exists idempotent", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		// Delete on non-existent file should not error (idempotent)
		err := store.Delete(ctx, "nonexistent.txt")
		if err != nil {
			t.Errorf("Delete on non-existent file should not error, got: %v", err)
		}
	})

	t.Run("err invalid path", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		err := store.Delete(ctx, "")
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath, got: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// List tests
// -----------------------------------------------------------------------------

func TestStore_List(t *testing.T) {
	t.Parallel()
	t.Run("empty", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		keys, err := store.List(ctx, "")
		if err != nil {
			t.Fatalf("List failed: %v", err)
		}
		if len(keys) != 0 {
			t.Errorf("expected empty list, got %d keys", len(keys))
		}
	})

	t.Run("with prefix", func(t *testing.T) {
		store := mockStoreWith(t, map[string]string{"a/1.txt": "1", "a/2.txt": "2", "b/3.txt": "3"})
		keys, err := store.List(t.Context(), "a/")
		if err != nil {
			t.Fatalf("List failed: %v", err)
		}
		if len(keys) != 2 {
			t.Errorf("expected 2 keys, got %d", len(keys))
		}
	})

	// TestStore_List_StringPrefixSemantics verifies List is a string-prefix match
	// (CONTRACT_STORAGE §List): a trailing "/" is part of the prefix and excludes
	// siblings that share the bare name; a partial final token matches.
	t.Run("string prefix semantics", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		mustPut(t, store, "day=2024-01-15/1.txt", []byte("1"))
		mustPut(t, store, "day=2024-01-150/2.txt", []byte("2"))
		mustPut(t, store, "day=2024-02-01/3.txt", []byte("3"))

		cases := []struct {
			prefix string
			want   int
		}{
			{"day=2024-01-15/", 1}, // trailing slash excludes the "-150" sibling
			{"day=2024-01-15", 2},  // bare string prefix includes it
			{"day=2024-01", 2},     // partial final token
			{"day=2030", 0},
			{"", 3},
		}
		for _, tc := range cases {
			keys, err := store.List(ctx, tc.prefix)
			if err != nil {
				t.Fatalf("List(%q): %v", tc.prefix, err)
			}
			if len(keys) != tc.want {
				t.Errorf("List(%q) = %v, want %d keys", tc.prefix, keys, tc.want)
			}
		}
		if _, err := store.List(ctx, "/"); !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("List(\"/\") = %v, want ErrInvalidPath", err)
		}
	})

	t.Run("with store prefix", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		store, err := lode.Prefixed(Bucket(mock, "test"), "datasets/")()
		if err != nil {
			t.Fatalf("Prefixed failed: %v", err)
		}

		mustPut(t, store, "foo/1.txt", []byte("1"))
		mustPut(t, store, "foo/2.txt", []byte("2"))

		keys, err := store.List(ctx, "foo/")
		if err != nil {
			t.Fatalf("List failed: %v", err)
		}
		if len(keys) != 2 {
			t.Errorf("expected 2 keys, got %d", len(keys))
		}

		// Keys should be relative (without store prefix)
		for _, key := range keys {
			if !slices.Contains([]string{"foo/1.txt", "foo/2.txt"}, key) {
				t.Errorf("unexpected key: %s", key)
			}
		}
	})

	t.Run("err invalid path", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.List(ctx, "../")
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath, got: %v", err)
		}
	})
}

// pagedPrefixClient simulates paginated S3 ListObjectsV2 responses for
// Delimiter="/" calls, including repeated CommonPrefixes across page boundaries.
type pagedPrefixClient struct {
	*MockS3Client
	pages   [][]string
	listErr error
	calls   int
}

func (p *pagedPrefixClient) ListObjectsV2(_ context.Context, params *s3api.ListObjectsV2Input, _ ...func(*s3api.Options)) (*s3api.ListObjectsV2Output, error) {
	if p.listErr != nil {
		return nil, p.listErr
	}
	idx := 0
	if tok := aws.ToString(params.ContinuationToken); tok != "" {
		errs.IgnoreResult(fmt.Sscanf(tok, "page-%d", &idx))
	}
	p.calls++
	if idx >= len(p.pages) {
		return &s3api.ListObjectsV2Output{IsTruncated: aws.Bool(false)}, nil
	}
	cps := make([]types.CommonPrefix, 0, len(p.pages[idx]))
	for _, cp := range p.pages[idx] {
		cps = append(cps, types.CommonPrefix{Prefix: aws.String(cp)})
	}
	out := &s3api.ListObjectsV2Output{
		CommonPrefixes: cps,
		IsTruncated:    aws.Bool(idx+1 < len(p.pages)),
	}
	if idx+1 < len(p.pages) {
		out.NextContinuationToken = aws.String(fmt.Sprintf("page-%d", idx+1))
	}
	return out, nil
}

func TestStore_ListPrefixes(t *testing.T) {
	t.Parallel()
	t.Run("empty", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		got, err := store.ListPrefixes(ctx, "datasets/")
		if err != nil {
			t.Fatalf("ListPrefixes failed: %v", err)
		}
		if len(got) != 0 {
			t.Errorf("expected empty prefixes, got %v", got)
		}
	})

	t.Run("shallow child prefixes only", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		for _, k := range []string{
			"datasets/beta/snapshots/s1/manifest.json",
			"datasets/alpha/latest",
			"datasets/alpha/snapshots/s1/data/data",
			"datasets/readme.txt",
			"volumes/vol1/latest",
		} {
			if err := store.Put(ctx, k, bytes.NewReader([]byte("x"))); err != nil {
				t.Fatalf("Put(%q): %v", k, err)
			}
		}

		got, err := store.ListPrefixes(ctx, "datasets/")
		if err != nil {
			t.Fatalf("ListPrefixes(datasets/): %v", err)
		}
		want := []string{"datasets/alpha/", "datasets/beta/"}
		if !slices.Equal(got, want) {
			t.Errorf("ListPrefixes(datasets/) = %v, want %v", got, want)
		}

		gotRoot, err := store.ListPrefixes(ctx, "")
		if err != nil {
			t.Fatalf("ListPrefixes(\"\"): %v", err)
		}
		wantRoot := []string{"datasets/", "volumes/"}
		if !slices.Equal(gotRoot, wantRoot) {
			t.Errorf("ListPrefixes(\"\") = %v, want %v", gotRoot, wantRoot)
		}
		if _, err := store.ListPrefixes(ctx, "/"); !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("ListPrefixes(\"/\") = %v, want ErrInvalidPath", err)
		}
	})

	t.Run("partial prefix", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		for _, k := range []string{
			"datasets/alpha/latest",
			"datasets/alpine/latest",
			"datasets/beta/latest",
		} {
			mustPut(t, store, k, []byte("x"))
		}

		got, err := store.ListPrefixes(ctx, "datasets/alp")
		if err != nil {
			t.Fatalf("ListPrefixes(datasets/alp): %v", err)
		}
		want := []string{"datasets/alpha/", "datasets/alpine/"}
		if !slices.Equal(got, want) {
			t.Errorf("ListPrefixes(datasets/alp) = %v, want %v", got, want)
		}
	})

	t.Run("pagination sorts and deduplicates across pages", func(t *testing.T) {
		ctx := t.Context()
		paged := &pagedPrefixClient{
			MockS3Client: NewMockS3Client(),
			pages: [][]string{
				{"datasets/charlie/", "datasets/alpha/"},
				{"datasets/alpha/", "datasets/bravo/"},
				{"datasets/delta/"},
			},
		}
		store, _ := New(paged, "test")

		got, err := store.ListPrefixes(ctx, "datasets/")
		if err != nil {
			t.Fatalf("ListPrefixes: %v", err)
		}
		want := []string{"datasets/alpha/", "datasets/bravo/", "datasets/charlie/", "datasets/delta/"}
		if !slices.Equal(got, want) {
			t.Errorf("got %v, want %v", got, want)
		}
		if paged.calls != 3 {
			t.Errorf("expected 3 ListObjectsV2 page calls, got %d", paged.calls)
		}
	})

	t.Run("invalid escaping prefix returns ErrInvalidPath", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		for _, bad := range []string{"..", "../", "../x", "a/../..", `a\b`, `..\x`} {
			if _, err := store.ListPrefixes(ctx, bad); !errors.Is(err, lode.ErrInvalidPath) {
				t.Errorf("ListPrefixes(%q) = %v, want ErrInvalidPath", bad, err)
			}
		}
	})

	t.Run("client error propagated", func(t *testing.T) {
		ctx := t.Context()
		boom := errors.New("boom")
		paged := &pagedPrefixClient{MockS3Client: NewMockS3Client(), listErr: boom}
		store, _ := New(paged, "test")

		if _, err := store.ListPrefixes(ctx, "datasets/"); !errors.Is(err, boom) {
			t.Errorf("got %v, want wrapped %v", err, boom)
		}
	})

	t.Run("backs Root.ListDatasets through lode.Prefixed", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		root := lode.Open(lode.Prefixed(Bucket(mock, "warehouse"), "prod"))

		for _, id := range []lode.DatasetID{"events", "users"} {
			ds, err := root.Records(ctx, id, lode.JSONL[lode.D]())
			if err != nil {
				t.Fatalf("Records(%q): %v", id, err)
			}
			if _, err := ds.Write(ctx, lode.R(lode.D{"k": string(id)}), nil); err != nil {
				t.Fatalf("Write(%q): %v", id, err)
			}
		}

		got, err := root.ListDatasets(ctx, lode.DatasetListOptions{})
		if err != nil {
			t.Fatalf("ListDatasets: %v", err)
		}
		want := []lode.DatasetID{"events", "users"}
		if !slices.Equal(got, want) {
			t.Errorf("ListDatasets = %v, want %v", got, want)
		}
	})
}

// -----------------------------------------------------------------------------
// ReadRange tests
// -----------------------------------------------------------------------------

func TestStore_ReadRange(t *testing.T) {
	t.Parallel()
	t.Run("basic", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("hello world")
		mustPut(t, store, "test.txt", content)

		// Read "world"
		data, err := store.ReadRange(ctx, "test.txt", 6, 5)
		if err != nil {
			t.Fatalf("ReadRange failed: %v", err)
		}
		if string(data) != "world" {
			t.Errorf("expected 'world', got %q", string(data))
		}
	})

	t.Run("beyond EOF", func(t *testing.T) {
		data, err := mockStoreWith(t, map[string]string{"test.txt": "hello"}).ReadRange(t.Context(), "test.txt", 3, 100)
		if err != nil {
			t.Fatalf("ReadRange failed: %v", err)
		}
		if string(data) != "lo" {
			t.Errorf("expected 'lo', got %q", string(data))
		}
	})

	t.Run("offset beyond EOF", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("hello")
		mustPut(t, store, "test.txt", content)

		// Offset beyond EOF - should return empty slice
		data, err := store.ReadRange(ctx, "test.txt", 100, 10)
		if err != nil {
			t.Fatalf("ReadRange failed: %v", err)
		}
		if len(data) != 0 {
			t.Errorf("expected empty slice, got %d bytes", len(data))
		}
	})

	t.Run("not found", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.ReadRange(ctx, "nonexistent.txt", 0, 10)
		if !errors.Is(err, lode.ErrNotFound) {
			t.Errorf("expected ErrNotFound, got: %v", err)
		}
	})

	t.Run("zero length", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("hello world")
		mustPut(t, store, "test.txt", content)

		// Zero-length read should return empty slice without error
		data, err := store.ReadRange(ctx, "test.txt", 5, 0)
		if err != nil {
			t.Fatalf("ReadRange with length=0 failed: %v", err)
		}
		if len(data) != 0 {
			t.Errorf("expected empty slice for length=0, got %d bytes", len(data))
		}
	})

	t.Run("zero length not found", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		// Zero-length read on non-existent file must return ErrNotFound per contract
		_, err := store.ReadRange(ctx, "nonexistent.txt", 0, 0)
		if !errors.Is(err, lode.ErrNotFound) {
			t.Errorf("expected ErrNotFound for zero-length read on missing file, got: %v", err)
		}
	})
}

func TestStore_ReadRange_Bounds(t *testing.T) {
	t.Parallel()
	t.Run("negative offset", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.ReadRange(ctx, "test.txt", -1, 10)
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for negative offset, got: %v", err)
		}
	})

	t.Run("negative length", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.ReadRange(ctx, "test.txt", 0, -1)
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for negative length, got: %v", err)
		}
	})

	t.Run("length overflow", func(t *testing.T) {
		// This test validates 32-bit platform protection.
		if math.MaxInt == math.MaxInt64 {
			t.Skip("length overflow check only applies to 32-bit platforms")
		}

		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		_, err := store.ReadRange(ctx, "test.txt", 0, math.MaxInt64)
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for length overflow, got: %v", err)
		}
	})

	t.Run("offset plus length overflow", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		// offset + length would overflow int64
		_, err := store.ReadRange(ctx, "test.txt", math.MaxInt64-10, 20)
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for offset+length overflow, got: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// ReaderAt tests
// -----------------------------------------------------------------------------

func TestStore_ReaderAt(t *testing.T) {
	t.Parallel()
	t.Run("basic", func(t *testing.T) {
		ra, err := mockStoreWith(t, map[string]string{"test.txt": "hello world"}).ReaderAt(t.Context(), "test.txt")
		if err != nil {
			t.Fatalf("ReaderAt failed: %v", err)
		}

		buf := make([]byte, 5)
		n, err := ra.ReadAt(buf, 6)
		if err != nil {
			t.Fatalf("ReadAt failed: %v", err)
		}
		if n != 5 || string(buf) != "world" {
			t.Errorf("expected 'world', got %q", string(buf[:n]))
		}
	})

	t.Run("concurrent reads", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("0123456789")
		mustPut(t, store, "test.txt", content)

		ra, err := store.ReaderAt(ctx, "test.txt")
		if err != nil {
			t.Fatalf("ReaderAt failed: %v", err)
		}

		// Read different offsets concurrently
		assert.NoGoRoutineLeak(t, func() {
			var wg sync.WaitGroup

			wg.Go(func() {
				buf := make([]byte, 3)
				n, err := ra.ReadAt(buf, 0)
				if err != nil || n != 3 || string(buf) != "012" {
					t.Errorf("read at 0: expected '012', got %q (err=%v)", string(buf[:n]), err)
				}
			})

			wg.Go(func() {
				buf := make([]byte, 3)
				n, err := ra.ReadAt(buf, 7)
				if err != nil || n != 3 || string(buf) != "789" {
					t.Errorf("read at 7: expected '789', got %q (err=%v)", string(buf[:n]), err)
				}
			})

			wg.Wait()
		})
	})

	assertMissingAndEmptyKeyErrors(t, "not found", func(st *Store, k string) error { _, err := st.ReaderAt(t.Context(), k); return err })

	t.Run("EOF", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		content := []byte("hello")
		mustPut(t, store, "test.txt", content)

		ra, err := store.ReaderAt(ctx, "test.txt")
		if err != nil {
			t.Fatalf("ReaderAt failed: %v", err)
		}

		// Read beyond EOF
		buf := make([]byte, 10)
		_, err = ra.ReadAt(buf, 100)
		if !errors.Is(err, io.EOF) {
			t.Errorf("expected io.EOF, got: %v", err)
		}
	})
}

// -----------------------------------------------------------------------------
// Test Mocks
// -----------------------------------------------------------------------------

// racingMockS3Client wraps MockS3Client and injects a race condition in
// CompleteMultipartUpload to test conditional completion guarantees.
type racingMockS3Client struct {
	*MockS3Client
	raceKey string // key to inject race condition for
}

// CompleteMultipartUpload injects a race condition before calling the parent.
// This simulates another writer creating the object between UploadPart and completion.
func (m *racingMockS3Client) CompleteMultipartUpload(ctx context.Context, params *s3api.CompleteMultipartUploadInput, opts ...func(*s3api.Options)) (*s3api.CompleteMultipartUploadOutput, error) {
	// Inject race condition: create the object just before completion check
	if m.raceKey != "" && aws.ToString(params.Key) == m.raceKey {
		m.mu.Lock()
		m.objects[m.raceKey] = []byte("race winner's data")
		m.mu.Unlock()
	}
	return m.MockS3Client.CompleteMultipartUpload(ctx, params, opts...)
}

// -----------------------------------------------------------------------------
// CompareAndSwap tests — S3 store
// -----------------------------------------------------------------------------

func TestStore_CompareAndSwap(t *testing.T) {
	t.Parallel()
	t.Run("create when empty", func(t *testing.T) {
		store := mockStoreWith(t, nil)
		mustCAS(t, store, "ptr/latest", "", "snap-1")
		assertStoreValue(t, store, "ptr/latest", "snap-1")
	})

	t.Run("update match", func(t *testing.T) {
		store := mockStoreWith(t, nil)
		mustCAS(t, store, "ptr/latest", "", "snap-1")
		mustCAS(t, store, "ptr/latest", "snap-1", "snap-2")
		assertStoreValue(t, store, "ptr/latest", "snap-2")
	})

	t.Run("conflict mismatch", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		if err := store.CompareAndSwap(ctx, "ptr/latest", "", "snap-1"); err != nil {
			t.Fatalf("initial create failed: %v", err)
		}

		err := store.CompareAndSwap(ctx, "ptr/latest", "stale", "snap-2")
		if !errors.Is(err, lode.ErrSnapshotConflict) {
			t.Errorf("expected ErrSnapshotConflict, got: %v", err)
		}
	})

	t.Run("conflict not exist", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		err := store.CompareAndSwap(ctx, "ptr/latest", "snap-0", "snap-1")
		if !errors.Is(err, lode.ErrSnapshotConflict) {
			t.Errorf("expected ErrSnapshotConflict, got: %v", err)
		}
	})

	t.Run("if match used", func(t *testing.T) {
		ctx := t.Context()
		mock := NewMockS3Client()
		store, _ := New(mock, "test")

		// Create initial content.
		if err := store.CompareAndSwap(ctx, "ptr/latest", "", "snap-1"); err != nil {
			t.Fatalf("initial create failed: %v", err)
		}

		// The first Put uses If-None-Match. Reset counter.
		mock.ResetCounts()

		// Update with matching content.
		if err := store.CompareAndSwap(ctx, "ptr/latest", "snap-1", "snap-2"); err != nil {
			t.Fatalf("CompareAndSwap update failed: %v", err)
		}

		// Should have called PutObject once (with If-Match).
		if mock.PutObjectCalls != 1 {
			t.Errorf("expected 1 PutObject call for update, got %d", mock.PutObjectCalls)
		}
	})

	t.Run("invalid path", func(t *testing.T) {
		ctx := t.Context()
		store, _ := New(NewMockS3Client(), "test")

		err := store.CompareAndSwap(ctx, "", "", "snap-1")
		if !errors.Is(err, lode.ErrInvalidPath) {
			t.Errorf("expected ErrInvalidPath for empty key, got: %v", err)
		}
	})
}

// casClient counts GetObject calls, can lose the response of the next
// PutObject after applying it, as a network timeout would, and can run a
// hook before the next PutObject, as a concurrent writer would.
type casClient struct {
	*MockS3Client
	gets            int
	losePutResponse bool
	beforePut       func()
}

func (c *casClient) GetObject(ctx context.Context, params *s3api.GetObjectInput, opts ...func(*s3api.Options)) (*s3api.GetObjectOutput, error) {
	c.gets++
	return c.MockS3Client.GetObject(ctx, params, opts...)
}

func (c *casClient) PutObject(ctx context.Context, params *s3api.PutObjectInput, opts ...func(*s3api.Options)) (*s3api.PutObjectOutput, error) {
	if hook := c.beforePut; hook != nil {
		c.beforePut = nil
		hook()
	}
	out, err := c.MockS3Client.PutObject(ctx, params, opts...)
	if err == nil && c.losePutResponse {
		c.losePutResponse = false
		return nil, errors.New("response lost")
	}
	return out, err
}

// pointerContent reads the object at ptr/latest.
func pointerContent(t *testing.T, store *Store) string {
	t.Helper()
	rc, err := store.Get(t.Context(), "ptr/latest")
	if err != nil {
		t.Fatalf("Get ptr/latest: %v", err)
	}
	defer errs.DiscardClose(rc)
	data, err := io.ReadAll(rc)
	if err != nil {
		t.Fatalf("read ptr/latest: %v", err)
	}
	return string(data)
}

// reset zeroes the call counts.
func (c *casClient) reset() {
	c.ResetCounts()
	c.gets = 0
}

// assertCalls requires the GetObject and PutObject calls since the last
// reset.
func (c *casClient) assertCalls(t *testing.T, what string, gets, puts int) {
	t.Helper()
	if c.gets != gets || c.PutObjectCalls != puts {
		t.Errorf("%s: %d GetObject and %d PutObject calls, want %d and %d", what, c.gets, c.PutObjectCalls, gets, puts)
	}
}

// swapThrough advances ptr/latest through contents in order, starting from
// expected, each step expecting the content of the previous one.
func swapThrough(t *testing.T, store *Store, expected string, contents ...string) {
	t.Helper()
	for _, next := range contents {
		if err := store.CompareAndSwap(t.Context(), "ptr/latest", expected, next); err != nil {
			t.Fatalf("CompareAndSwap %q -> %q: %v", expected, next, err)
		}
		expected = next
	}
}

// assertConflict requires CompareAndSwap from expected to fail with
// ErrSnapshotConflict.
func assertConflict(t *testing.T, store *Store, expected, replacement string) {
	t.Helper()
	if err := store.CompareAndSwap(t.Context(), "ptr/latest", expected, replacement); !errors.Is(err, lode.ErrSnapshotConflict) {
		t.Fatalf("CompareAndSwap %q -> %q: %v, want ErrSnapshotConflict", expected, replacement, err)
	}
}

// assertPointer requires ptr/latest to hold want.
func assertPointer(t *testing.T, store *Store, want string) {
	t.Helper()
	if got := pointerContent(t, store); got != want {
		t.Errorf("ptr/latest = %q, want %q", got, want)
	}
}

// CompareAndSwap reads the object only when the precondition of its write is
// unknown, and a precondition that proves wrong falls back to that read, so
// every outcome matches the read-first behavior.
func TestStore_CompareAndSwap_Requests(t *testing.T) {
	t.Parallel()
	newPair := func(t *testing.T) (*casClient, *Store) {
		t.Helper()
		client := &casClient{MockS3Client: NewMockS3Client()}
		store, err := New(client, "test")
		if err != nil {
			t.Fatal(err)
		}
		return client, store
	}
	sharing := func(t *testing.T, client *casClient) *Store {
		t.Helper()
		store, err := New(client, "test")
		if err != nil {
			t.Fatal(err)
		}
		return store
	}

	t.Run("create writes without reading", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, store, "", "snap-1")
		client.assertCalls(t, "create", 0, 1)
	})

	t.Run("replacing its own version writes without reading", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, store, "", "snap-0")
		client.reset()
		swapThrough(t, store, "snap-0", "snap-1")
		client.assertCalls(t, "first replacement (a creation records nothing)", 1, 1)
		client.reset()
		swapThrough(t, store, "snap-1", "snap-2")
		client.assertCalls(t, "second replacement", 0, 1)
		assertPointer(t, store, "snap-2")
	})

	t.Run("a version replaced by another writer is read and conflicts", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, store, "", "snap-0", "snap-1")
		swapThrough(t, sharing(t, client), "snap-1", "snap-2")
		// The record of snap-1 is now stale: its If-Match write is refused,
		// and the read that follows finds snap-2.
		client.reset()
		assertConflict(t, store, "snap-1", "snap-3")
		client.assertCalls(t, "stale record", 1, 1)
		assertPointer(t, store, "snap-2")
	})

	t.Run("a version deleted by another writer is read and conflicts", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, store, "", "snap-0", "snap-1")
		if err := sharing(t, client).Delete(t.Context(), "ptr/latest"); err != nil {
			t.Fatal(err)
		}
		// The If-Match write on the recorded snap-1 finds no object (404),
		// and the read that follows finds none either.
		client.reset()
		assertConflict(t, store, "snap-1", "snap-2")
		client.assertCalls(t, "deleted object", 1, 1)
	})

	t.Run("an object deleted between the read and the write conflicts", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, sharing(t, client), "", "snap-0")
		client.beforePut = func() {
			if err := sharing(t, client).Delete(t.Context(), "ptr/latest"); err != nil {
				t.Fatal(err)
			}
		}
		assertConflict(t, store, "snap-0", "snap-1")
	})

	t.Run("an existing empty object satisfies an empty expectation", func(t *testing.T) {
		client, store := newPair(t)
		if _, err := client.MockS3Client.PutObject(t.Context(), &s3api.PutObjectInput{
			Bucket: aws.String("test"), Key: aws.String("ptr/latest"), Body: strings.NewReader(""),
		}); err != nil {
			t.Fatal(err)
		}
		swapThrough(t, store, "", "snap-1")
		assertPointer(t, store, "snap-1")
	})

	t.Run("an existing object refuses an empty expectation", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, sharing(t, client), "", "snap-1")
		assertConflict(t, store, "", "snap-2")
		assertPointer(t, store, "snap-1")
	})

	t.Run("a record keeps a digest, not the content", func(t *testing.T) {
		_, store := newPair(t)
		large := strings.Repeat("x", 1<<20)
		swapThrough(t, store, "", "snap-0", large)
		rec, ok := store.versions.byKey["ptr/latest"]
		if !ok {
			t.Fatal("no record after a replacement")
		}
		if rec.digest != sha256.Sum256([]byte(large)) {
			t.Error("the record does not identify the replacement content")
		}
		swapThrough(t, store, large, "snap-2")
		assertPointer(t, store, "snap-2")
	})

	t.Run("a creation leaves no record", func(t *testing.T) {
		_, store := newPair(t)
		for _, key := range []string{"tomb/a", "tomb/b", "ptr/latest"} {
			if err := store.CompareAndSwap(t.Context(), key, "", "x"); err != nil {
				t.Fatal(err)
			}
		}
		if n := len(store.versions.byKey); n != 0 {
			t.Errorf("after three creations: %d records, want 0", n)
		}
	})

	t.Run("the record is bounded and forgets deleted keys", func(t *testing.T) {
		_, store := newPair(t)
		for i := range maxVersions + 10 {
			key := fmt.Sprintf("ptr/%d", i)
			for _, step := range [][2]string{{"", "a"}, {"a", "b"}} {
				if err := store.CompareAndSwap(t.Context(), key, step[0], step[1]); err != nil {
					t.Fatal(err)
				}
			}
		}
		if n := len(store.versions.byKey); n != maxVersions {
			t.Errorf("after %d replaced keys: %d records, want %d", maxVersions+10, n, maxVersions)
		}
		key := fmt.Sprintf("ptr/%d", maxVersions+9) // recorded last, so never evicted
		if _, ok := store.versions.byKey[key]; !ok {
			t.Fatalf("%s has no record before Delete", key)
		}
		if err := store.Delete(t.Context(), key); err != nil {
			t.Fatal(err)
		}
		if _, ok := store.versions.byKey[key]; ok {
			t.Errorf("Delete(%s) kept its record", key)
		}
	})

	t.Run("a lost response forgets the version", func(t *testing.T) {
		client, store := newPair(t)
		swapThrough(t, store, "", "snap-0", "snap-1")
		client.losePutResponse = true
		if err := store.CompareAndSwap(t.Context(), "ptr/latest", "snap-1", "snap-2"); err == nil {
			t.Fatal("lost response: CompareAndSwap succeeded, want an error")
		}
		// The write was applied, so a caller that still expects snap-1
		// conflicts; the store reads the object instead of trying a
		// precondition it can no longer trust.
		client.reset()
		assertConflict(t, store, "snap-1", "snap-3")
		client.assertCalls(t, "after a lost response", 1, 0)
	})
}

// Compile-time interface assertion.
var _ lode.ConditionalWriter = (*Store)(nil)

func mockStoreWith(t *testing.T, initial map[string]string) *Store {
	t.Helper()
	st, err := New(NewMockS3Client(), "test")
	if err != nil {
		t.Fatal(err)
	}
	for k, v := range initial {
		if err := st.Put(t.Context(), k, bytes.NewReader([]byte(v))); err != nil {
			t.Fatal(err)
		}
	}
	return st
}

func mustCAS(t *testing.T, st *Store, key, expected, next string) {
	t.Helper()
	if err := st.CompareAndSwap(t.Context(), key, expected, next); err != nil {
		t.Fatalf("CompareAndSwap(%q -> %q): %v", expected, next, err)
	}
}

func assertStoreValue(t *testing.T, st *Store, key, want string) {
	t.Helper()
	rc, err := st.Get(t.Context(), key)
	if err != nil {
		t.Fatalf("Get(%q): %v", key, err)
	}
	defer errs.DiscardClose(rc)
	data, _ := io.ReadAll(rc)
	if string(data) != want {
		t.Errorf("Get(%q) = %q, want %q", key, data, want)
	}
}

func assertMissingAndEmptyKeyErrors(t *testing.T, notFoundName string, call func(*Store, string) error) {
	t.Helper()
	for _, tc := range []struct {
		name, key string
		want      error
	}{
		{notFoundName, "nonexistent.txt", lode.ErrNotFound},
		{"err invalid path", "", lode.ErrInvalidPath},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if err := call(mockStoreWith(t, nil), tc.key); !errors.Is(err, tc.want) {
				t.Errorf("call(%q) = %v, want %v", tc.key, err, tc.want)
			}
		})
	}
}

// writeAndRewind fills f with data and seeks back to the start, so a failed
// setup write fails the test instead of feeding the upload a short file.
func writeAndRewind(t *testing.T, f *os.File, data []byte) {
	t.Helper()
	if _, err := f.Write(data); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Seek(0, 0); err != nil {
		t.Fatal(err)
	}
}

// mustPut writes data at key and fails the test on error, so a broken
// fixture cannot pass as a result.
func mustPut(t *testing.T, store lode.Store, key string, data []byte) {
	t.Helper()
	if err := store.Put(t.Context(), key, bytes.NewReader(data)); err != nil {
		t.Fatal(err)
	}
}
