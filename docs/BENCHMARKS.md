# Benchmarks

Central index of all Lode benchmarks.

## Results

Results from two environments to contextualize the range of expected performance.

| Machine | CPU | Cores | Sampling | Notes |
|---------|-----|------:|----------|-------|
| Workstation | AMD Ryzen 9 5900XT | 16C/32T | `-count=10`, benchstat median | Bare metal, high single-thread clock |
| CI | AMD EPYC 7763 | 4 vCPU | `-count=10`, benchstat median | GitHub Actions shared runner |

Both: linux/amd64, Go 1.25, Docker-local S3 backends.

### In-memory

Workstation, v0.10.0 (`99cb592`, 2026-10-19), `-count=10`, benchstat medians.
The CI rows are historical values from the v0.8.0 run and are not comparable
with the v0.10.0 workstation rows (the same workstation benchmark moved from
135,400 to 183,200 ns/op between those revisions as the benchmark and the
write path changed); a cross-machine ratio needs both machines on one
revision, which the next CI benchmark run will provide.

| Benchmark | Machine | ns/op | B/op | allocs/op |
|-----------|---------|------:|-----:|----------:|
| `BenchmarkDataset_SequentialWrites` | Workstation | 183,200 ± 2% | 101,396 ± 1% | 760 |
| | CI (v0.8.0) | 177,600 ± 4% | 99,702 ± 0% | 680 |
| `BenchmarkDataset_SequentialWrites_StoreCallCount` | Workstation | 187,400 ± 1% | 104,960 ± 0% | 773 |
| | CI (v0.8.0) | 188,000 ± 3% | 101,881 ± 0% | 687 |
| `BenchmarkDataset_Read` | Workstation | 9,826 ± 3% | 8,573 ± 0% | 70 |
| `BenchmarkJSONLCodec_Decode/records=3` | Workstation | 3,728 ± 3% | 6,129 ± 0% | 70 |
| `BenchmarkJSONLCodec_Decode/records=1000` | Workstation | 1,145,000 ± 1% | 671,744 ± 0% | 23,000 |
| `BenchmarkJSONLCodec_Decode/records=100000` | Workstation | 120,900,000 ± 3% | 72,142,438 ± 0% | 2,300,000 |
| `BenchmarkDataset_StreamWrite` | Workstation | 13,230 ± 3% | 6,584 ± 0% | 33 |
| `BenchmarkVolume_ReadAt` | Workstation | 19,710 ± 2% | 9,056 ± 0% | 44 |
| `BenchmarkParquetCodec_Encode` | Workstation | 197,500 ± 6% | 530,842 ± 1% | 514 |
| `BenchmarkParquetCodec_Decode` | Workstation | 80,060 ± 5% | 89,119 ± 0% | 1,000 |
| `BenchmarkFindCoveringBlocks/blocks=10…10000` | Workstation | 94 – 109 ± 3% | 144 | 2 |
| `BenchmarkMergeBlocks/existing=10…10000/new=3` | Workstation | 354 – 198,000 ± 7% | 904 – 483,635 | 5 |

The v0.10.0 hygiene restructuring was measured against the pre-restructuring
code on the same machine (count=10): time geomean −2.4% with every Dataset
and Volume path within noise. Allocations per op, tag `v0.9.1` → v0.10.0:
`SequentialWrites` 720 → 760 (20 writes per op, so +2 per `Write`),
`StreamWrite` 30 → 33, `Read` 69 → 70, `Volume_ReadAt` 43 → 44 — the shared
commit-loop closure and the generic snapshot wrapper. Reproduce with
`go test -bench='Dataset_SequentialWrites$' -benchmem -run='^$' ./lode/` at
each revision; allocation counts are deterministic. The first cut of that restructuring had regressed
`Volume_ReadAt` to 126 allocs/op and `SequentialWrites` by +36%; both were
found by this comparison and fixed before merge, which is why the comparison
is part of the release checklist.

The `Read` and `JSONLCodec_Decode` rows were measured after the JSON Lines
decoder stopped allocating a 64 KiB buffer for every file it decodes
(`-count=8`). A read of a three-record file then allocates 88 percent fewer
bytes and takes 42 percent less time; decoding files of one thousand and one
hundred thousand records takes the same time as before, within noise.

The buffer grows by doubling from four kibibytes to the longest line, so a
file whose lines are longer than about thirty-two kibibytes allocates the
intermediate buffers that the former fixed buffer avoided.
`BenchmarkJSONLCodec_DecodeLineLength` measures that cost on files of ten
records: with lines of one kibibyte the decoder allocates 76 percent fewer
bytes and takes 26 percent less time than before; with lines of sixteen
kibibytes it is unchanged; with lines of forty-eight and two hundred
fifty-six kibibytes it allocates 11 and 2 percent more bytes, in the same
time. Avoiding both costs would require a buffer pool shared across decodes,
which would be package-level state.

The zstd compressor reuses its encoders, each of which runs on one
goroutine. `BenchmarkZstd_Compress` measures one stream of a reused
compressor. Before the change, each stream built a new encoder:

| Stream | Before | After |
|---|---|---|
| 1 KiB | 222–230 µs, 2.35 MB, 45 allocations | 4–6 µs, 9 KB, 1 allocation |
| 64 MiB | 2.4–3.8 GB/s, 19.2 MB, 1,593 allocations | 3.6–3.8 GB/s, 93 KB, 3 allocations |

The runs took three samples each on an Apple M5, the earlier with four
processors and the later with two. A dataset that commits one small record
at a time paid the full encoder on every write, so zstd cost such a writer
about twenty times the time of an uncompressed write. It now costs about
one and a half times.

## Allocation Gates

`TestAllocationGates` in `lode/alloc_test.go` and `lode/volume/alloc_test.go`
holds each hot path of the Dataset and Volume APIs to a ceiling on the
allocations per operation and on the bytes they allocate, measured on the
in-memory store with the head known. The gates run in every `go test`
without the race detector, which adds allocations of its own.

Snapshot IDs and Volume block paths vary from one fixture to the next: an ID
begins with the decimal time of its write and ends with random hex, and a
block path ends with random hex before `.bin`. `encoding/json/v2` caches
decoded strings in slots chosen by the first and last bytes of each string,
so the number of decoded strings that collide in that cache varies with the
clock and the hex. Over 100 runs of one build with random fixtures, the
Volume Commit gate's figure ranged from 87 to 105 allocations against a
ceiling of 105, and on the Windows runner it reached 107 and 108.

The Read, ReadAt, and Commit gates therefore measure a fixed corpus of
fixtures. Each fixture runs in a `testing/synctest` bubble, whose clock
starts at midnight UTC 2000-01-01 whatever the date, and
`testing/cryptotest.SetGlobalRandom` seeds `crypto/rand` with the fixture's
seed, so production code generates its IDs and paths as it always does,
from a reproducible clock and source. Every fixture must meet both
ceilings, and each gate logs the figures of all its fixtures. The pool of
`encoding/json/v2` decoders keeps each decoder's string cache, so a pooled
decoder would carry strings from earlier fixtures into the next one; each
measurement therefore runs on one processor and starts with two garbage
collections, which empty every `sync.Pool`. With those controls, each of
100 seeds measured the same figure in every gate on two runs in each of two
processes. The seeded source allocates a buffer for each read
(`crypto/internal/fips140/drbg`), so the seeded Commit figure counts one
allocation, for the ID of the new snapshot, that production does not.

A corpus holds the seeds 1 to 10, fixed before any was measured, and the
first seed among 1 to 100 that measured the gate's highest figure, so the
gate also holds the fixture nearest its ceiling:

| Seeded gate | Seeds 1–10 | Over seeds 1–100 | Highest seed |
|-------------|------------|------------------|--------------|
| Read of three records | 65 on every fixture | 65, and 67 on 7 seeds | 24, at 67 |
| Volume ReadAt within one of ten blocks | 25, and 27 on seeds 1, 6, and 10 | 25 to 29 | 76, at 29 |
| Volume Commit of one block onto a small volume | 93 to 100, median 97 | 90 to 105, median 98 | 75, at 105 |

The corpus fixes each figure, so a change moves every fixture by the
allocations that it adds. Three allocations added inside `Volume.Commit`
raised each fixture by exactly three. One allocation added to every
measured operation failed the Read gate at seed 24 (68 against 67), the
Commit gate at seed 75 (106 against 105), and each unseeded gate; ReadAt
passed at 30, because its ceiling of 36 lies seven allocations above its
highest fixture. The Write, StreamWrite, and Decode gates measure one
fixture with random hex, because their figures did not vary and the seeded
source would add an allocation for each ID that they generate.

The gates count the allocations of the whole test binary, so each measurement starts after a
garbage collection; a collection that earlier tests leave pending would
otherwise add to a figure. No collection runs during a measurement either.
A collection empties the caches of `sync.Pool`, and the measured operation
then allocates what it would have reused, by an amount that depends on when
the collection falls. The byte ceiling catches a
single oversized allocation, such as a fixed buffer, which the allocation
count does not; each byte ceiling is the measured figure rounded up to the
next 64 bytes, because map growth in the in-memory store varies it by a few
bytes. The Read gate's allocation count also depends on the snapshot it
reads. `encoding/json/v2` caches decoded strings in 256 slots chosen by a hash
of each string's first and last 8 bytes. Of the strings that a Read decodes,
only the snapshot ID changes in those bytes from write to write; the object
path changes only in its middle, and `created_at` decodes as a time without
the cache. When the ID shares a slot with a string that every Read decodes,
the two evict each other, and each costs one more allocation per Read. At
lode#430 the gate measured 61 against a ceiling of 63: to read the older
empty snapshots, that change decodes every manifest's `row_count` through a
pointer, which costs the current snapshot one allocation. The current
ceiling is in the table below, and the corpus figures above. The
ceilings below were measured
with Go 1.27.3; the benchmark
figures in the other sections were measured with Go 1.25.

| Gate | Allocations | Bytes |
|------|------------:|------:|
| Write of three records | 68 | 7,360 |
| Read of three records | 67 | 10,368 |
| Blob StreamWrite of one kibibyte | 45 | 8,384 |
| Record StreamWrite of three records | 80 | 8,320 |
| JSONL Decode of three records | 33 | 5,568 |
| Volume ReadAt within one of ten blocks | 36 | 10,816 |
| Volume Commit of one block onto a small volume | 105 | 284,160 |

A change that exceeds a ceiling fails the test and must justify the increase
in its pull request before the ceiling is raised. A change that reduces a
figure lowers the ceiling to the new figure in the same pull request (`task
gates` reports the exact figures), so the gates never retain unused headroom.
Manifest format `1.1.0` recorded the codec description, partition keys, and
path names in every manifest, whereas format `1.2.0` (`V1_API_DECISIONS.md`
D12) replaces the `paths` object with `flat,omitempty`, shrinking manifests
on default layouts. D12 also streams uncompressed `Blobs.StreamWrite` calls
directly into `Store.Put` without an `io.Pipe` or background goroutine,
retains the opened manifest on `WithAnchor(id)` views so `Snapshot(id)` and
`Read(id)` avoid a second manifest `Get`, derives `ListPartitions` directly
from listed Hive keys with zero manifest `Get` calls when indexed, and uses
`PrefixLister` in `ListDatasets` (`O(D)` instead of `O(N)`). A toolchain or
dependency upgrade that moves the figures resets the ceilings in the
upgrade's pull request. `task gates` runs each gate three times and reports
the ceilings that each measurement calls for, one per fixture for a seeded
gate, with the byte figure already rounded. A
byte figure near a multiple of 64 can round to either side, so a ceiling is
reset to the highest figure that a gate reports. For a seeded gate that is
the highest figure of its corpus, which every run reproduces. A change that
moves the figures can also move the highest seed, so a reset measures seeds
1 to 100 again, by passing the seeds 11 to 100 to `testutil.CorpusSeeds` in
a local edit of the gate table. For each seeded gate it keeps the first seed
that measures the highest allocation figure, and when that seed does not
also measure the highest rounded byte figure, it adds the first seed that
does. Today one seed holds both maxima in each gate: Read 24 at 67
allocations and 9,600 bytes, ReadAt 76 at 29 and 9,216, and Commit 75 at
105 and 261,696.

Under Go 1.27, `encoding/json` uses its v2 implementation; with
`GOEXPERIMENT=nojsonv2` the Read and ReadAt figures do not vary with the
fixture, so the variation lies in the standard library, not in Lode. The
Read and ReadAt ceilings still carry a two-allocation allowance for a cache
collision from when those gates measured one random fixture.

### S3 (Docker-local)

| Benchmark | Machine | ns/op | B/op | allocs/op | S3 requests/op |
|-----------|---------|------:|-----:|----------:|---------------:|
| `BenchmarkS3_FirstWrite/LocalStack` | Workstation | 18,980,000 ± 7% | 734,748 ± 1% | 7,540 | 13 |
| `BenchmarkS3_FirstWrite/RustFS` | Workstation | 104,200,000 ± 5% | 722,866 ± 2% | 7,352 | 13 |
| `BenchmarkS3_SteadyWrite/LocalStack` | Workstation | 7,364,000 ± 5% | 319,836 ± 2% | 2,919 | 5 |
| `BenchmarkS3_SteadyWrite/RustFS` | Workstation | 36,140,000 ± 6% | 309,648 ± 2% | 2,873 | 5 |

The figures are medians of ten runs on an AMD Ryzen 9 5900XT, measured on
Lode v0.12.0 with Go 1.27.3. Neither benchmark has a CI figure yet.

Both benchmarks write three records and read them back in each iteration,
and each reports its S3 requests per iteration beside its allocations.
Nearly all allocations occur in the AWS SDK, at about five hundred and fifty
per request, so the allocation count follows the request count. The
request count does not vary with the machine, so a change in it identifies
a change in Lode's protocol, while the allocation count also moves with the
toolchain and the SDK.

- `BenchmarkS3_FirstWrite` opens a new dataset in each iteration, so it
  measures a dataset's first commit. Opening the dataset reads the pointer
  and, finding none, lists the snapshots and the dataset's directory to
  check the writer's settings and to detect a history under another layout
  (CONTRACT_WRITE_API §Settings). The commit writes the data object,
  repeats that check, stages a copy of the manifest so that a later commit
  can adopt an abandoned first commit (CONTRACT_CORE §Head Pointer), creates
  the pointer, writes the manifest, and deletes the staged copy. The read
  takes two Gets. The total is thirteen requests.
- `BenchmarkS3_SteadyWrite` writes through one handle after the dataset's
  first two commits, which is the common case. Each commit writes the data
  object, replaces the pointer, and writes the manifest; the adapter knows
  the pointer's version from its own last replacement, so it does not read
  the pointer first. The read takes two Gets, for five requests in all. The
  second commit reads the pointer once more, because the adapter records a
  pointer's version when it replaces the pointer but not when it creates
  it, so both commits precede the timer.

The single benchmark that these replace, `BenchmarkS3_WriteRoundTrip`,
measured only the first commit. Its allocations rose from 2,970 in
February to 4,904 when the persistent `latest` pointer (#127) and CAS
pointer updates (#135) added requests, and fell to 4,261 when the adapter
stopped reading a pointer whose version it knew (#246). The staged first
commit and the settings checks of v0.11.0 and v0.12.0 then raised a first
commit to thirteen requests, which is the figure above.

> **Note:** S3 numbers reflect Docker-local round-trip latency, not production S3.
> The `SequentialWrites` benchmarks inject 1 ms of latency on `List` and `Get`
> (`latencyStore`); the warm head-pointer path issues neither per write, so the
> figure measures Lode's own work plus `Put`/CAS, not the simulated store.
> These results are informational — use them for relative comparison, not absolute targets.
>
> Allocation counts are stable across machines. Latency varies with CPU,
> Docker runtime, and scheduler noise, so absolute S3 latency depends on
> the container environment, not the library.

### Maintenance scans

`TestMaintenanceRequestBudget` and `BenchmarkMaintenanceRequestBudget` in
`lode/maintain/request_budget_test.go` measure the requests of
`inspect.VerifyDataset` and `maintain.MigrateIndexFirst` on paired forms of
one Hive dataset: a legacy form (formats 1.0.0 and 1.2.0, no partition
references, no `index-complete.json`) and the form that live migration
leaves. The fixtures hold snapshots that span several partitions,
pre-canonical snapshots, retained partition manifest copies, tombstones,
orphan objects, and staged attempts. Each phase runs through the request
meter, and each call is attributed to its operation and to the role of its
key. The test holds the inspection and dry-run phases to zero mutating
requests and unchanged stored bytes, and both forms to the same rows,
tombstones, orphans, and staged attempts.

A scan, which both inspection and migration begin with, issues one List of
the whole dataset and reads, with up to 64 concurrent Gets:

| Read | Gets |
|---|---|
| `latest` and `index-complete.json` | 2 |
| Tombstones | T |
| Canonical manifests | one per canonical snapshot |
| Partition references | one per reference |
| Partition manifest copies | one per pre-canonical snapshot, and P per tombstone |

Here L is the number of live snapshots, P the partitions that each owns,
and T the number of tombstones. A legacy dataset has no references, so its
scan takes 2 + L + T(1 + P) Gets. The migrated dataset holds L + 1
canonical manifests and L·P references, so its scan takes
3 + L + L·P + T(1 + P) Gets. Migration therefore multiplies the Gets of
every later inspection by about 1 + P for each live snapshot. The partition
manifest copies that a tombstone check reads no longer exist after an
expiry, so each of those T·P Gets finds nothing.

A dry-run migration issues exactly the Gets of an inspection, because it
plans its repairs from the scan without reading again. A live migration adds,
for each pre-canonical snapshot it promotes and each snapshot whose
references it backfills, two `Exists` fence checks, one Get of `latest`,
and the Puts of the batch. These fences and Puts run 64 batches at a time,
with each batch's Puts in turn. The activation then adds a fixed eight
requests: three Gets of `latest`, a staged copy's Put and Delete, the
CompareAndSwap of `latest`, and the Puts of the activation manifest and of
`index-complete.json`. The test holds every phase to its complete count of
calls by operation and key role, so a call that a formula does not name
fails it.

The List is one call but S3 returns it in pages of 1,000 keys, fetched one
after another, so it costs ⌈K / 1000⌉ sequential requests for a dataset of K
keys. Data objects, references, and retained partition copies all count
toward K, although the scan reads none of the data objects. Only two
batches of Gets run concurrently, 64 at a time: the tombstones, canonical
manifests, and references together, then the partition copies of the
pre-canonical snapshots. The pointer, the marker, and the tombstone copy
checks run one after another, each tombstone's P checks in turn. When each
request takes the same latency, a scan's wall time is therefore about

1 + ⌈K / 1000⌉ + ⌈(T + canonical manifests + references) / 64⌉ + ⌈C / 64⌉ + 1 + T·P

latencies, where C is the number of pre-canonical snapshots. The serial T·P
term does not shrink with concurrency, so on a dataset with many tombstones
it can exceed the concurrent Gets.

`BenchmarkMaintenanceRequestBudget` measured these phases on two legacy
fixtures of four partitions per snapshot, 50 orphan objects, and 5 staged
attempts. Numbering the snapshots from 1 in commit order, each snapshot is
expired if its number is a multiple of 25; otherwise pre-canonical if it is
a multiple of 16; otherwise it retains partition copies if it is a multiple
of 4. The head, the last snapshot, is never expired or pre-canonical, so
snapshot 250 or 1,000 stays live, and snapshots 400 and 800 are expired
rather than pre-canonical. Read and Written are the bytes of the
Gets and the Puts. The figures are means of
three iterations (`-benchtime=3x`) at `3d52a73` on a fifth-generation Apple
silicon machine with two processors and Go 1.27.3. They are synthetic: the store is in memory with
1 ms injected per request, not S3, and a 1 ms timer on this machine
sleeps somewhat longer than 1 ms.

| Fixture | Phase | Requests | Gets | Not found | List pages | Keys | Read (B) | Written (B) | Wall (ms) |
|---|---|---:|---:|---:|---:|---:|---:|---:|---:|
| 250 snapshots (L = 241, C = 15, T = 9) | Legacy inspection | 290 | 288 | 37 | 2 | 1,495 | 228,834 | 0 | 75.9 |
| | Legacy dry run | 290 | 288 | 37 | 2 | 1,495 | 228,834 | 0 | 74.7 |
| | Live migration | 2,045 | 547 | 37 | 2 | 1,495 | 238,158 | 188,184 | 147.4 |
| | Migrated inspection | 1,256 | 1,253 | 36 | 3 | 2,476 | 403,135 | 0 | 87.1 |
| | Migrated dry run | 1,256 | 1,253 | 36 | 3 | 2,476 | 403,135 | 0 | 87.7 |
| 1,000 snapshots (L = 961, C = 60, T = 39) | Legacy inspection | 1,164 | 1,158 | 157 | 6 | 5,804 | 914,824 | 0 | 261.1 |
| | Legacy dry run | 1,164 | 1,158 | 157 | 6 | 5,804 | 914,824 | 0 | 257.1 |
| | Live migration | 8,139 | 2,182 | 157 | 6 | 5,804 | 951,688 | 746,582 | 419.8 |
| | Migrated inspection | 5,013 | 5,003 | 156 | 10 | 9,710 | 1,607,524 | 0 | 384.2 |
| | Migrated dry run | 5,013 | 5,003 | 156 | 10 | 9,710 | 1,607,524 | 0 | 371.5 |

Every phase reached 64 concurrent Gets. On the larger fixture, migration
multiplies the Gets of an inspection by 4.3 but its wall time by 1.5. By
the model above, the legacy scan takes about 180 latencies, of which 156
are the serial tombstone copy checks, and the migrated scan about 244: the
3,844 added reference Gets run 64 at a time and cost about 60 latencies.
How the costs divide on another dataset depends on its own L, P, T, and
K, which these fixtures do not measure. The 3,391 and 1,228 seconds
reported for the consumer dataset are observations of that dataset, not
reproduced here.

The costs a later change could reduce, and what each would give up:

- **Reading every reference.** A reference holds its schema name and format
  version and the dataset, snapshot, and partition that its key already
  names (`internal/partref`). Reading it lets
  inspection report a reference whose content does not match its key
  (`invalid-reference`). Checking references by key alone would remove L·P
  Gets from every scan of a migrated dataset, but it would no longer detect
  a corrupted reference, so it would narrow what `VerifyDataset` verifies.
  It would need to be a separate, explicitly lighter operation.
- **Tombstone copy checks.** Each tombstone checks P partition copies,
  which after an expiry finds nothing. The Gets confirm that no live
  partition copy contradicts the tombstone. Running them concurrently, as
  the other reads run, would keep that verification and remove the serial
  T·P term from the wall time. Removing them would instead need the same
  explicit reduction in coverage.
- **The listing.** The sequential pages grow with every data object. A scan
  that listed only the metadata it reads would need a listing by key role,
  which the dataset layout does not provide, because data objects share
  their snapshot's partition prefix with its reference. It would also stop
  verifying what the data keys show: inspection reports a data object under
  a snapshot that no manifest names as an orphan, so a metadata-only
  listing would report no orphaned data objects. It would still report an
  orphaned reference, because it would list references. That too would be a lighter operation,
  not an equivalent `VerifyDataset`.

### Migration restart

`TestMigrateIndexFirst_RestartsAtEachPublicationBoundary` in
`lode/maintain/restart_test.go` models a process that dies at each
publication boundary of `maintain.MigrateIndexFirst`. At the interrupted
store call it copies the store, before that call's own reconciliation runs,
and restarts the migration from the copy. It runs on the memory and FS
stores. The fixture is a legacy Hive dataset of two-partition snapshots:
historical partition-only manifests (format `1.0.0`), legacy `1.2.0`
snapshots, retained partition copies, tombstones, an orphan, a staged
attempt, and one current-format snapshot with its references.

Each row checks the interrupted call's outcome and the durable state it
left. After the restart, every original snapshot keeps its object
inventory, and exactly one activation is added. Every data object, every
row, and the fixture's staged attempt stay byte for byte. The marker names
the index-first protocol through the activation, a reader reports the index
complete, and a further migration finds the dataset already migrated. No
state before the activation commits reports a complete index.

| Boundary | Interrupted call | Durable state at the crash | Restart |
|---|---|---|---|
| Promotion `Put` fails | fails | no new canonical manifest | promotes, backfills, activates |
| Promotion `Put` applied, answer lost | fails | one more canonical manifest | the fresh scan skips it |
| Reference backfill fails partway | fails | two references written | backfills the rest |
| Reference `Put` applied, answer lost | fails | one reference written | backfills the rest |
| Activation staged, swap not applied | fails | old head, the activation's staged attempt | stages and commits a new activation |
| Activation swap applied, answer lost | completes | new pending head, staged attempt, no canonical manifest or marker | completes that activation under its own ID |
| Activation committed, marker `Put` fails | fails | committed activation, no marker | writes the marker only |
| Marker `Put` applied, answer lost | fails | committed activation and marker | already migrated |

The committed-but-unmarked state separates two meanings of completeness.
`inspect.VerifyDataset` reports `IndexComplete`, because the committed head
records `partition_index: "complete"`. A Hive reader's `IndexComplete`
reports false until the marker exists. In that state a partition-filtered
`Manifests` call with `RequireComplete` yields `ErrIndexIncomplete` and
stops, so a caller defers that listing or retries it after the marker
repair.

`TestMigrateIndexFirst_RestartRespectsAnExpiryAfterTheInterruption` expires
a snapshot that the interrupted call had not yet repaired. The restart
writes no manifest or reference for it, keeps its tombstone byte for byte,
and leaves the dataset healthy and complete to inspection and readers.

`TestMigrateIndexFirst_RestartCost` meters the restart after each boundary
against an uninterrupted migration of the same fixture. Both run on the
memory store with one worker, so the interruption point and every count
reproduce (synthetic, logical store calls). The uninterrupted migration
makes 92 requests: 1 listing, 37 `Get`, 26 `Exists`, 26 `Put`, 1 `Delete`,
and 1 compare-and-swap.

| Boundary | Restart requests | `Get` | `Exists` | `Put` | Swaps |
|---|--:|--:|--:|--:|--:|
| Promotion `Put` fails | 92 | 37 | 26 | 26 | 1 |
| Promotion `Put` applied, answer lost | 88 | 36 | 24 | 25 | 1 |
| Reference backfill fails partway | 77 | 35 | 18 | 21 | 1 |
| Reference `Put` applied, answer lost | 80 | 35 | 20 | 22 | 1 |
| Activation staged, swap not applied | 50 | 44 | 0 | 3 | 1 |
| Activation swap applied, answer lost | 94 | 87 | 1 | 2 | 0 |
| Activation committed, marker `Put` fails | 45 | 43 | 0 | 1 | 0 |
| Marker `Put` applied, answer lost | 43 | 42 | 0 | 0 | 0 |

A restart repeats the whole scan: it lists the dataset and reads its
metadata again. The restart does not know which writes the interrupted call
confirmed. It repairs what the fresh scan finds unrepaired, so an applied
promotion or reference is skipped, not written again. The `ErrPathExists`
comparison in the write path covers an object that appears between the scan
and its write. A restart from a pending activation completes it, which
scans the dataset a second time. Nothing persists between the calls except
the objects already stored, so a restart costs the scan plus the remaining
repairs.

The table supersedes the earlier interrupted-`Put` restart test, whose
three cases it covers on a richer fixture with stronger checks.
`TestMaintain_RecoverFenceReuseMalformedPointerAndAppliedCAS` still covers
an applied swap that the history engine confirms within one call.
`TestMigrateIndexFirst_OnlineConcurrencyAndFencing` covers concurrent writers
and a legacy commit during activation. At the S3 adapter,
`TestStore_Put_OwnUploadAfterLostResponse` and
`TestStore_CompareAndSwap_Requests` cover a lost upload answer and the swap's
requests on a mock client, and both pass. The container-backed S3
integration tests did not run, because this workstation has no Docker.


## Benchmark inventory

| Benchmark | Location | Backend | Status |
|-----------|----------|---------|--------|
| `BenchmarkDataset_SequentialWrites` | `lode/dataset_bench_test.go` | In-memory (latency-injected) | Done |
| `BenchmarkDataset_SequentialWrites_StoreCallCount` | `lode/dataset_bench_test.go` | In-memory (fault store) | Done |
| `BenchmarkS3_FirstWrite/LocalStack`, `BenchmarkS3_FirstWrite/RustFS` | `lode/s3/bench_integration_test.go` | LocalStack, RustFS | Done |
| `BenchmarkS3_SteadyWrite/LocalStack`, `BenchmarkS3_SteadyWrite/RustFS` | `lode/s3/bench_integration_test.go` | LocalStack, RustFS | Done |
| `BenchmarkDataset_Read` | `lode/bench_test.go` | In-memory | Done |
| `BenchmarkDataset_StreamWrite` | `lode/bench_test.go` | In-memory | Done |
| `BenchmarkVolume_ReadAt` | `lode/volume/bench_test.go` | In-memory (10 committed blocks) | Done |
| `BenchmarkParquetCodec_Encode` | `lode/bench_test.go` | In-memory | Done |
| `BenchmarkParquetCodec_Decode` | `lode/bench_test.go` | In-memory | Done |
| `BenchmarkJSONLCodec_Decode` | `lode/bench_test.go` | In-memory (three, one thousand, and one hundred thousand records) | Done |
| `BenchmarkJSONLCodec_DecodeLineLength` | `lode/bench_test.go` | In-memory (lines of 1, 16, 48, and 256 KiB) | Done |
| `BenchmarkZstd_Compress` | `lode/bench_test.go` | None (1 KiB and 64 MiB streams) | Done |
| `BenchmarkMaintenanceRequestBudget` | `lode/maintain/request_budget_test.go` | In-memory (1 ms injected per request) | Done |
| `BenchmarkFindCoveringBlocks` | `lode/volume/volume_test.go` | In-memory | Done |
| `BenchmarkMergeBlocks` | `lode/volume/volume_test.go` | In-memory | Done |

### Planned

| Benchmark | Backend | Notes |
|-----------|---------|-------|
| Streaming record write round-trip | S3 (LocalStack/RustFS) | `Records.StreamWrite` path |
| Compressed write round-trip | S3 (LocalStack/RustFS) | gzip/zstd codec variants |
| Volume commit round-trip | S3 (LocalStack/RustFS) | Multi-block Volume write path |

## Running benchmarks

`task bench` runs **all** benchmarks — in-memory and S3 integration:

```bash
task s3:up      # start LocalStack + RustFS
task bench      # run all benchmarks
task s3:down    # stop services
```

In-memory benchmarks always run. S3 benchmarks require services to be up first.

### Statistical comparison

`task bench:stat` runs all benchmarks with `-count=10` and pipes results through
[benchstat](https://pkg.go.dev/golang.org/x/perf/cmd/benchstat) for statistical
summaries. Raw output is saved to `bench-inmemory.txt` and `bench-s3.txt`.

```bash
task s3:up          # start LocalStack + RustFS
task bench:stat     # -count=10, benchstat summary
task s3:down        # stop services
```

To compare two runs (e.g. before and after a change):

```bash
# Save baseline
mv bench-inmemory.txt baseline-inmemory.txt

# Make changes, re-run
task bench:stat

# Compare
task bench:compare -- baseline-inmemory.txt bench-inmemory.txt
```

> **Note:** benchstat requires multiple samples (`-count=10`) to produce
> meaningful confidence intervals. Single-sample comparisons will show `~`
> (no significant difference) for most benchmarks.

### Manual invocation

```bash
# In-memory only
go test -bench=. -benchmem -run=^$ ./lode/...

# S3 benchmarks (with services running)
go test -bench=. -benchmem -run=^$ ./lode/s3/... -integration
```
