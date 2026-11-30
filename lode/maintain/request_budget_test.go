package maintain_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pithecene/lode/internal/datasetlayout"
	"github.com/pithecene/lode/internal/history"
	"github.com/pithecene/lode/internal/testutil"
	"github.com/pithecene/lode/lode"
	"github.com/pithecene/lode/lode/inspect"
	"github.com/pithecene/lode/lode/maintain"
)

// budgetSpec describes a synthetic Hive dataset whose maintenance request
// budget is measured before and after MigrateIndexFirst. Every snapshot writes
// one row into each of Partitions distinct partitions, so references and data
// objects grow as Snapshots × Partitions.
type budgetSpec struct {
	Snapshots    int // committed writes, including the expired ones
	Partitions   int // distinct partitions per snapshot
	PreCanonEach int // every n-th live snapshot keeps only partition manifest copies
	CopyEach     int // every n-th other live snapshot also retains partition manifest copies
	ExpireEach   int // every n-th snapshot (never the head) is expired to a tombstone
	Orphans      int // data objects under snapshot IDs that no manifest names
	Staged       int // staged attempts for snapshot IDs that never committed
}

func (s budgetSpec) String() string {
	return fmt.Sprintf("S=%d/P=%d", s.Snapshots, s.Partitions)
}

// budgetShape counts what a fixture holds, so measured requests can be
// checked against closed forms in these terms.
type budgetShape struct {
	Live         int // committed, unexpired snapshots
	PreCanonical int // live snapshots without a canonical manifest
	Copied       int // live canonical snapshots that retain partition copies
	Tombstones   int
}

var budgetGrammar = datasetlayout.NewGrammar(false, true)

const budgetDataset = "events"

// budgetFixture is a legacy (format 1.0.0/1.2.0, no references, no marker)
// Hive dataset with the controls the scan distinguishes: multi-partition
// snapshots, pre-canonical snapshots, retained partition manifest copies,
// tombstones, orphan objects, and staged attempts.
type budgetFixture struct {
	spec   budgetSpec
	shape  budgetShape
	layout lode.Layout
	store  lode.RangeStore
}

func buildBudgetFixture(tb testing.TB, spec budgetSpec) budgetFixture {
	tb.Helper()
	store := lode.NewMemory()
	layout := lode.Hive("day", "run_id")
	ds, err := lode.Open(lode.Use(store)).Records(tb.Context(), budgetDataset, lode.JSONL[lode.D](), lode.WithLayout(layout))
	if err != nil {
		tb.Fatal(err)
	}
	snaps := writeBudgetSnapshots(tb, ds, spec)
	shape := budgetShape{}
	for i, snap := range snaps {
		shape.add(tb, store, ds, spec, i, i == len(snaps)-1, snap)
	}
	addBudgetControls(tb, store, spec)
	if err := store.Delete(tb.Context(), budgetGrammar.IndexCompletePath(budgetDataset)); err != nil {
		tb.Fatal(err)
	}
	return budgetFixture{spec: spec, shape: shape, layout: layout, store: store}
}

func writeBudgetSnapshots(tb testing.TB, ds *lode.Records[lode.D], spec budgetSpec) []*lode.Snapshot {
	tb.Helper()
	snaps := make([]*lode.Snapshot, 0, spec.Snapshots)
	for i := range spec.Snapshots {
		rows := make([]lode.D, 0, spec.Partitions)
		for p := range spec.Partitions {
			rows = append(rows, lode.D{"day": fmt.Sprintf("2026-11-%02d", p+1), "run_id": fmt.Sprintf("r-%05d", i), "n": i*spec.Partitions + p})
		}
		snap, err := ds.Write(tb.Context(), lode.R(rows...), nil)
		if err != nil {
			tb.Fatal(err)
		}
		snaps = append(snaps, snap)
	}
	return snaps
}

// add expires, downgrades, or copies snapshot i according to spec. The head
// stays a canonical 1.2.0 snapshot so migration has a legacy head to activate.
func (s *budgetShape) add(tb testing.TB, store lode.Store, ds *lode.Records[lode.D], spec budgetSpec, i int, head bool, snap *lode.Snapshot) {
	tb.Helper()
	parts := budgetPartitions(snap)
	switch {
	case !head && everyNth(i, spec.ExpireEach):
		if _, err := ds.Expire(tb.Context(), lode.ExpireRequest{IDs: []lode.SnapshotID{snap.ID}}); err != nil {
			tb.Fatal(err)
		}
		s.Tombstones++
		return
	case !head && everyNth(i, spec.PreCanonEach):
		makeBudgetPreCanonical(tb, store, snap.ID, parts)
		s.PreCanonical++
	case everyNth(i, spec.CopyEach):
		makeBudgetLegacy12(tb, store, snap.ID, parts)
		copyBudgetManifest(tb, store, snap.ID, parts)
		s.Copied++
	default:
		makeBudgetLegacy12(tb, store, snap.ID, parts)
	}
	s.Live++
}

func everyNth(i, n int) bool { return n > 0 && i%n == n-1 }

func budgetPartitions(snap *lode.Snapshot) []string {
	var parts []string
	for _, obj := range snap.Objects {
		sp, ok := budgetGrammar.Parse(obj.Path)
		if ok && sp.Partition != "" && !slices.Contains(parts, sp.Partition) {
			parts = append(parts, sp.Partition)
		}
	}
	slices.Sort(parts)
	return parts
}

// makeBudgetPreCanonical rewrites snapshot id as a format 1.0.0 snapshot whose
// manifest exists only as a copy in each owned partition, as pre-canonical
// writers left it.
func makeBudgetPreCanonical(tb testing.TB, store lode.Store, id lode.SnapshotID, parts []string) {
	tb.Helper()
	canonKey := budgetGrammar.ManifestPath(budgetDataset, string(id))
	mutateRawManifest(tb, store, canonKey, func(m map[string]any) {
		m["format_version"] = "1.0.0"
		for _, k := range []string{"publication_protocol", "partition_index", "partition_keys", "codec_description"} {
			delete(m, k)
		}
	})
	copyBudgetManifest(tb, store, id, parts)
	mustDeleteAll(tb, store, canonKey)
	for _, p := range parts {
		mustDeleteAll(tb, store, budgetGrammar.ReferencePathInPartition(budgetDataset, string(id), p))
	}
}

func copyBudgetManifest(tb testing.TB, store lode.Store, id lode.SnapshotID, parts []string) {
	tb.Helper()
	raw := readRaw(tb, store, budgetGrammar.ManifestPath(budgetDataset, string(id)))
	for _, p := range parts {
		if err := store.Put(tb.Context(), budgetGrammar.ManifestPathInPartition(budgetDataset, string(id), p), bytes.NewReader(raw)); err != nil {
			tb.Fatal(err)
		}
	}
}

func addBudgetControls(tb testing.TB, store lode.Store, spec budgetSpec) {
	tb.Helper()
	for i := range spec.Orphans {
		key := budgetGrammar.DataFilePath(budgetDataset, string(history.NewID()), fmt.Sprintf("day=2026-12-01/run_id=orphan-%03d", i), "part-0.jsonl")
		mustPut(tb, store, key, "{}\n")
	}
	for range spec.Staged {
		mustPut(tb, store, budgetGrammar.StagedAttemptPath(budgetDataset, string(history.NewID()), 0), "{}")
	}
}

func mustPut(tb testing.TB, store lode.Store, key, body string) {
	tb.Helper()
	if err := store.Put(tb.Context(), key, strings.NewReader(body)); err != nil {
		tb.Fatal(err)
	}
}

func mustDeleteAll(tb testing.TB, store lode.Store, keys ...string) {
	tb.Helper()
	for _, k := range keys {
		if err := store.Delete(tb.Context(), k); err != nil {
			tb.Fatal(err)
		}
	}
}

func readRaw(tb testing.TB, store lode.Store, key string) []byte {
	tb.Helper()
	rc, err := store.Get(tb.Context(), key)
	if err != nil {
		tb.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	raw, err := io.ReadAll(rc)
	if err != nil {
		tb.Fatal(err)
	}
	return raw
}

// storeContents returns every key under the dataset with its bytes, so a
// phase that must not mutate storage can be compared before and after.
func storeContents(tb testing.TB, store lode.Store) map[string]string {
	tb.Helper()
	keys, err := store.List(tb.Context(), budgetGrammar.DatasetPrefix(budgetDataset))
	if err != nil {
		tb.Fatal(err)
	}
	out := make(map[string]string, len(keys))
	for _, k := range keys {
		out[k] = string(readRaw(tb, store, k))
	}
	return out
}

// cloneStore copies src into a fresh in-memory store, so each benchmark
// iteration migrates its own disposable copy of one fixture.
func cloneStore(tb testing.TB, src lode.Store) lode.RangeStore {
	tb.Helper()
	dst := lode.NewMemory()
	for k, v := range storeContents(tb, src) {
		mustPut(tb, dst, k, v)
	}
	return dst
}

// keyClass names the role of a dataset key, checked in order. The meter's own
// metadata/data split does not separate manifests from references, which is
// the distinction this measurement exists to make.
var keyClasses = []struct {
	name  string
	match func(string) bool
}{
	{"latest", func(k string) bool { return strings.HasSuffix(k, "/latest") }},
	{"index-marker", func(k string) bool { return strings.HasSuffix(k, "/index-complete.json") }},
	{"tombstone", func(k string) bool { return strings.Contains(k, "/expired/") }},
	{"staged", func(k string) bool { return strings.Contains(k, "/staged/") }},
	{"aborted", func(k string) bool { return strings.Contains(k, "/aborted/") }},
	{"reference", func(k string) bool { return strings.HasSuffix(k, "/reference") }},
	{"partition-manifest", func(k string) bool {
		return strings.Contains(k, "/partitions/") && strings.HasSuffix(k, "/manifest.json")
	}},
	{"canonical-manifest", func(k string) bool { return strings.HasSuffix(k, "/manifest.json") }},
	{"prefix", func(k string) bool { return strings.HasSuffix(k, "/") }},
}

func classifyKey(k string) string {
	for _, c := range keyClasses {
		if c.match(k) {
			return c.name
		}
	}
	return "data"
}

// latencyStore delays each request by a fixed latency to model a remote store,
// beneath the meter so that delayed requests count as in flight. A List costs
// one latency per simulated page, because S3 fetches pages one after another.
type latencyStore struct {
	lode.RangeStore
	latency time.Duration
}

func (s latencyStore) wait(ctx context.Context, n int) {
	if s.latency <= 0 || n <= 0 {
		return
	}
	t := time.NewTimer(time.Duration(n) * s.latency)
	defer t.Stop()
	select {
	case <-t.C:
	case <-ctx.Done():
	}
}

func (s latencyStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	s.wait(ctx, 1)
	return s.RangeStore.Get(ctx, key)
}

func (s latencyStore) Exists(ctx context.Context, key string) (bool, error) {
	s.wait(ctx, 1)
	return s.RangeStore.Exists(ctx, key)
}

func (s latencyStore) Put(ctx context.Context, key string, r io.Reader) error {
	s.wait(ctx, 1)
	return s.RangeStore.Put(ctx, key, r)
}

func (s latencyStore) Delete(ctx context.Context, key string) error {
	s.wait(ctx, 1)
	return s.RangeStore.Delete(ctx, key)
}

func (s latencyStore) CompareAndSwap(ctx context.Context, key, expected, replacement string) error {
	s.wait(ctx, 1)
	return s.RangeStore.CompareAndSwap(ctx, key, expected, replacement)
}

func (s latencyStore) List(ctx context.Context, prefix string) ([]string, error) {
	keys, err := s.RangeStore.List(ctx, prefix)
	s.wait(ctx, 1+max(len(keys)-1, 0)/testutil.DefaultListPageSize)
	return keys, err
}

func (s latencyStore) ListPrefixes(ctx context.Context, prefix string) ([]string, error) {
	pl, ok := s.RangeStore.(lode.PrefixLister)
	if !ok {
		return nil, errors.New("latencyStore: inner store does not list prefixes")
	}
	s.wait(ctx, 1)
	return pl.ListPrefixes(ctx, prefix)
}

// budgetStore wraps a RequestMeter and attributes each call to an operation
// and key class, counting Gets that found nothing separately. Every call is
// also a request in the meter's totals.
type budgetStore struct {
	*testutil.RequestMeter

	mu       sync.Mutex
	calls    map[string]int64
	notFound map[string]int64
}

func newBudgetStore(inner lode.RangeStore, latency time.Duration) *budgetStore {
	b := &budgetStore{RequestMeter: testutil.NewRequestMeter(latencyStore{RangeStore: inner, latency: latency})}
	b.SetOnCall(func(op, key string) {
		b.mu.Lock()
		b.calls[op+" "+classifyKey(key)]++
		b.mu.Unlock()
	})
	b.reset()
	return b
}

func (b *budgetStore) reset() {
	b.RequestMeter.Reset()
	b.mu.Lock()
	defer b.mu.Unlock()
	b.calls = make(map[string]int64)
	b.notFound = make(map[string]int64)
}

func (b *budgetStore) Get(ctx context.Context, key string) (io.ReadCloser, error) {
	rc, err := b.RequestMeter.Get(ctx, key)
	if errors.Is(err, lode.ErrNotFound) {
		b.mu.Lock()
		b.notFound["Get "+classifyKey(key)]++
		b.mu.Unlock()
	}
	return rc, err
}

// phaseBudget is one maintenance phase's measured request budget.
type phaseBudget struct {
	Stats    testutil.RequestStats
	Calls    map[string]int64 // "<op> <key class>" → calls
	NotFound map[string]int64 // "Get <key class>" → calls that found nothing
	Wall     time.Duration
}

func (b *budgetStore) measure(fn func()) phaseBudget {
	b.reset()
	start := time.Now()
	fn()
	wall := time.Since(start)
	b.mu.Lock()
	defer b.mu.Unlock()
	return phaseBudget{Stats: b.RequestMeter.Snapshot(), Calls: maps.Clone(b.calls), NotFound: maps.Clone(b.notFound), Wall: wall}
}

func (p phaseBudget) mutations() int64 { return p.Stats.Puts + p.Stats.Deletes + p.Stats.CAS }

func (p phaseBudget) String() string {
	var sb strings.Builder
	fmt.Fprintf(&sb, "requests=%d lists=%d pages=%d keys=%d gets=%d exists=%d puts=%d deletes=%d cas=%d bytes=%d peakGets=%d wall=%s",
		p.Stats.TotalRequests(), p.Stats.Lists, p.Stats.ListPages, p.Stats.ListedKeys, p.Stats.Gets, p.Stats.Exists,
		p.Stats.Puts, p.Stats.Deletes, p.Stats.CAS, p.Stats.GetBytes, p.Stats.PeakGetFlight, p.Wall.Round(time.Microsecond))
	for _, k := range slices.Sorted(maps.Keys(p.Calls)) {
		fmt.Fprintf(&sb, "\n    %-32s %6d", k, p.Calls[k])
		if nf := p.NotFound[k]; nf > 0 {
			fmt.Fprintf(&sb, "  (%d not found)", nf)
		}
	}
	return sb.String()
}

// budgetPhase is one named phase of a run.
type budgetPhase struct {
	name     string
	budget   phaseBudget
	readOnly bool
}

// budgetRun holds each phase's budget, the reports the phases produced, and
// the stored contents around the phases that must not mutate storage.
type budgetRun struct {
	legacyInspect, legacyDryRun, liveMigrate, migratedInspect, migratedDryRun phaseBudget

	legacyReport, legacyReportAfterDryRun, migratedReport *inspect.DatasetReport
	dryRun, live, idempotent                              *maintain.MigrationReport

	legacyBefore, legacyAfter, migratedBefore, migratedAfter map[string]string
}

// phases lists each phase of a run in the order runBudgetPhases runs them.
func (r *budgetRun) phases() []budgetPhase {
	return []budgetPhase{
		{"legacy-inspect", r.legacyInspect, true},
		{"legacy-dryrun", r.legacyDryRun, true},
		{"live-migrate", r.liveMigrate, false},
		{"migrated-inspect", r.migratedInspect, true},
		{"migrated-dryrun", r.migratedDryRun, true},
	}
}

// runBudgetPhases measures inspection, dry-run migration, live migration,
// post-migration inspection, and a post-migration dry run, in that order, on
// store, which it migrates. With snapshot set, it records the stored contents
// around the read-only phases.
func runBudgetPhases(tb testing.TB, store lode.RangeStore, latency time.Duration, snapshot bool) budgetRun {
	tb.Helper()
	bs := newBudgetStore(store, latency)
	factory := lode.Use[lode.Store](bs)
	ctx := tb.Context()
	var r budgetRun
	contents := func(dst *map[string]string) {
		if snapshot {
			*dst = storeContents(tb, store)
		}
	}
	step := func(dst *phaseBudget, fn func() error) {
		var err error
		*dst = bs.measure(func() { err = fn() })
		if err != nil {
			tb.Fatal(err)
		}
	}
	verify := func(out **inspect.DatasetReport) func() error {
		return func() (err error) {
			*out, err = inspect.VerifyDataset(ctx, factory, budgetDataset)
			return err
		}
	}
	migrate := func(out **maintain.MigrationReport, opts ...maintain.Option) func() error {
		return func() (err error) {
			*out, err = maintain.MigrateIndexFirst(ctx, factory, budgetDataset, opts...)
			return err
		}
	}
	contents(&r.legacyBefore)
	step(&r.legacyInspect, verify(&r.legacyReport))
	step(&r.legacyDryRun, migrate(&r.dryRun, maintain.WithDryRun()))
	contents(&r.legacyAfter)
	if err := verify(&r.legacyReportAfterDryRun)(); err != nil {
		tb.Fatal(err)
	}
	step(&r.liveMigrate, migrate(&r.live))
	contents(&r.migratedBefore)
	step(&r.migratedInspect, verify(&r.migratedReport))
	step(&r.migratedDryRun, migrate(&r.idempotent, maintain.WithDryRun()))
	contents(&r.migratedAfter)
	return r
}

var budgetSpecs = []budgetSpec{
	{Snapshots: 24, Partitions: 1, PreCanonEach: 6, CopyEach: 4, ExpireEach: 8, Orphans: 3, Staged: 2},
	{Snapshots: 24, Partitions: 3, PreCanonEach: 6, CopyEach: 4, ExpireEach: 8, Orphans: 3, Staged: 2},
	{Snapshots: 48, Partitions: 3, PreCanonEach: 6, CopyEach: 4, ExpireEach: 8, Orphans: 5, Staged: 4},
}

// TestMaintenanceRequestBudget measures each maintenance phase on paired
// legacy and migrated forms of one dataset and holds the structural results
// and read-only phases fixed.
func TestMaintenanceRequestBudget(t *testing.T) {
	t.Parallel()
	for _, spec := range budgetSpecs {
		t.Run(spec.String(), func(t *testing.T) {
			t.Parallel()
			fx := buildBudgetFixture(t, spec)
			rowsBefore := readAllDatasetRows(t, fx.store, fx.layout)
			r := runBudgetPhases(t, fx.store, 0, true)
			for _, p := range r.phases() {
				t.Logf("%s %s: %s", spec, p.name, p.budget)
			}
			assertBudgetReadOnly(t, &r)
			assertBudgetStructure(t, fx, &r)
			assertBudgetFormulas(t, fx, &r)
			if got := readAllDatasetRows(t, fx.store, fx.layout); !slices.Equal(got, rowsBefore) {
				t.Errorf("rows drifted across migration: got %d rows, want %d", len(got), len(rowsBefore))
			}
		})
	}
}

func assertBudgetReadOnly(t *testing.T, r *budgetRun) {
	t.Helper()
	for _, p := range r.phases() {
		if n := p.budget.mutations(); p.readOnly && n != 0 {
			t.Errorf("%s issued %d mutating requests, want 0", p.name, n)
		}
	}
	if !maps.Equal(r.legacyBefore, r.legacyAfter) {
		t.Error("legacy inspection or dry run changed stored contents")
	}
	if !maps.Equal(r.migratedBefore, r.migratedAfter) {
		t.Error("migrated inspection or dry run changed stored contents")
	}
	if !reflect.DeepEqual(r.legacyReport, r.legacyReportAfterDryRun) {
		t.Errorf("legacy report changed across the dry run:\nbefore %+v\nafter  %+v", r.legacyReport, r.legacyReportAfterDryRun)
	}
}

type budgetCount struct {
	name      string
	got, want int
}

// assertBudgetStructure checks that the legacy and migrated forms of the
// fixture report the same controls, and that the dry run reports the repairs
// the live migration made.
func assertBudgetStructure(t *testing.T, fx budgetFixture, r *budgetRun) {
	t.Helper()
	sh, spec := fx.shape, fx.spec
	legacy, migrated := r.legacyReport, r.migratedReport
	for _, c := range []budgetCount{
		{"legacy committed snapshots", legacy.CommittedSnapshots, sh.Live},
		{"legacy canonical manifests", legacy.CanonicalManifests, sh.Live - sh.PreCanonical},
		{"legacy pre-canonical", len(legacy.PreCanonical), sh.PreCanonical},
		{"legacy missing references", len(legacy.MissingReferences), sh.Live * spec.Partitions},
		{"legacy tombstones", legacy.Tombstones, sh.Tombstones},
		{"legacy orphan objects", len(legacy.OrphanObjects), spec.Orphans},
		{"legacy pending staged", len(legacy.PendingStaged), spec.Staged},
		{"legacy issues", len(legacy.Issues), 0},
		{"dry-run promoted manifests", r.dryRun.PromotedManifests, sh.PreCanonical},
		{"dry-run backfilled references", r.dryRun.BackfilledReferences, sh.Live * spec.Partitions},
		{"live promoted manifests", r.live.PromotedManifests, sh.PreCanonical},
		{"live backfilled references", r.live.BackfilledReferences, sh.Live * spec.Partitions},
		{"migrated committed snapshots", migrated.CommittedSnapshots, sh.Live + 1},
		{"migrated canonical manifests", migrated.CanonicalManifests, sh.Live + 1},
		{"migrated tombstones", migrated.Tombstones, sh.Tombstones},
	} {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
	if !migrated.Healthy() || !migrated.IndexComplete {
		t.Errorf("migrated report not healthy and index-complete: %+v", migrated)
	}
	if !slices.Equal(migrated.OrphanObjects, legacy.OrphanObjects) || !slices.Equal(migrated.PendingStaged, legacy.PendingStaged) {
		t.Errorf("controls drifted: orphans %v → %v, staged %v → %v", legacy.OrphanObjects, migrated.OrphanObjects, legacy.PendingStaged, migrated.PendingStaged)
	}
	if !r.dryRun.DryRun || r.live.ActivationSnapshotID == "" || !r.idempotent.AlreadyMigrated || r.idempotent.ActivationSnapshotID != "" {
		t.Errorf("dry run %+v, live %+v, idempotent %+v", r.dryRun, r.live, r.idempotent)
	}
}

// scanGets returns the Gets one scan issues per key class: the pointer, each
// tombstone, each canonical manifest, each reference, one partition copy per
// pre-canonical snapshot, the index marker, and, for each tombstone, the
// partition copies of its owned partitions, which an expiry has deleted.
func scanGets(sh budgetShape, p int, migrated bool) map[string]int64 {
	canonical, refs, preCanonical := sh.Live-sh.PreCanonical, 0, sh.PreCanonical
	if migrated {
		canonical, refs, preCanonical = sh.Live+1, sh.Live*p, 0
	}
	return map[string]int64{
		"Get latest":             1,
		"Get tombstone":          int64(sh.Tombstones),
		"Get canonical-manifest": int64(canonical),
		"Get reference":          int64(refs),
		"Get partition-manifest": int64(preCanonical + sh.Tombstones*p),
		"Get index-marker":       1,
	}
}

// assertBudgetFormulas holds each read-only phase's Gets per key class, and
// the live migration's per-batch fence checks and reference Puts, to the
// closed forms in the fixture's shape. A scan issues one List of the whole
// dataset.
func assertBudgetFormulas(t *testing.T, fx budgetFixture, r *budgetRun) {
	t.Helper()
	sh, p := fx.shape, fx.spec.Partitions
	want := map[string]map[string]int64{
		"legacy-inspect":   scanGets(sh, p, false),
		"legacy-dryrun":    scanGets(sh, p, false),
		"migrated-inspect": scanGets(sh, p, true),
	}
	for _, ph := range r.phases() {
		if ph.budget.Stats.Lists != 1 && ph.readOnly {
			t.Errorf("%s Lists = %d, want 1", ph.name, ph.budget.Stats.Lists)
		}
		for k, w := range want[ph.name] {
			if got := ph.budget.Calls[k]; got != w {
				t.Errorf("%s %q = %d, want %d", ph.name, k, got, w)
			}
		}
	}
	live := r.liveMigrate.Calls
	for _, c := range []budgetCount{
		{"live Exists tombstone (promotion fences)", int(live["Exists tombstone"]), 2 * sh.PreCanonical},
		{"live Exists canonical-manifest (backfill fences)", int(live["Exists canonical-manifest"]), 2 * sh.Live},
		{"live Put reference", int(live["Put reference"]), sh.Live * p},
	} {
		if c.got != c.want {
			t.Errorf("%s = %d, want %d", c.name, c.got, c.want)
		}
	}
}

var budgetBenchSpecs = []budgetSpec{
	{Snapshots: 250, Partitions: 4, PreCanonEach: 16, CopyEach: 4, ExpireEach: 25, Orphans: 50, Staged: 5},
	{Snapshots: 1000, Partitions: 4, PreCanonEach: 16, CopyEach: 4, ExpireEach: 25, Orphans: 50, Staged: 5},
}

// BenchmarkMaintenanceRequestBudget runs every maintenance phase on a fresh
// copy of a legacy fixture, with 1 ms injected per request (one per simulated
// List page) and the default concurrency of 64, and reports each phase's wall
// time, requests, Gets, and peak concurrent Gets. The figures are synthetic:
// the latency model is not an S3 measurement.
func BenchmarkMaintenanceRequestBudget(b *testing.B) {
	for _, spec := range budgetBenchSpecs {
		b.Run(spec.String(), func(b *testing.B) {
			fx := buildBudgetFixture(b, spec)
			for b.Loop() {
				b.StopTimer()
				store := cloneStore(b, fx.store)
				b.StartTimer()
				r := runBudgetPhases(b, store, time.Millisecond, false)
				for _, p := range r.phases() {
					b.ReportMetric(float64(p.budget.Wall.Milliseconds()), p.name+"-ms")
					b.ReportMetric(float64(p.budget.Stats.TotalRequests()), p.name+"-requests")
					b.ReportMetric(float64(p.budget.Stats.Gets), p.name+"-gets")
					b.ReportMetric(float64(p.budget.Stats.PeakGetFlight), p.name+"-peakgets")
				}
			}
		})
	}
}

// makeBudgetLegacy12 rewrites snapshot id's canonical manifest as format 1.2.0
// and deletes its partition references, as a 1.2.0 writer left it.
func makeBudgetLegacy12(tb testing.TB, store lode.Store, id lode.SnapshotID, parts []string) {
	tb.Helper()
	mutateRawManifest(tb, store, budgetGrammar.ManifestPath(budgetDataset, string(id)), func(m map[string]any) {
		m["format_version"] = "1.2.0"
		delete(m, "publication_protocol")
		delete(m, "partition_index")
	})
	for _, p := range parts {
		mustDeleteAll(tb, store, budgetGrammar.ReferencePathInPartition(budgetDataset, string(id), p))
	}
}
