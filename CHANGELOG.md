# Changelog

This file records every notable change to Lode.

This changelog follows the format of [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and Lode adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

---

## [Unreleased]

---

## [0.20.2] - 2027-01-02

### Security

- **Crafted brotli data in a Parquet file no longer crashes or hangs a read**: Lode upgrades `github.com/andybalholm/brotli` to v1.2.7, which resolves GHSA-c9gr-gmg4-2vqv (GO-2026-6888). In earlier releases of that module, crafted brotli data made the decoder panic or loop without end. Lode's Parquet codec encodes no brotli columns, but it decodes them in a file that another program wrote.
- **Windows system calls**: Lode upgrades `golang.org/x/sys` to v0.44.0, which resolves GO-2026-5024, an integer overflow in `windows.NewNTUnicodeString`. Lode does not call that function.

---

## [0.20.1] - 2026-12-13

### Security

- **A crafted zstd frame no longer crashes a read**: Lode upgrades `github.com/klauspost/compress` to v1.20.2, which resolves GHSA-fpmh-frq8-7rj8. In earlier releases of that module, a crafted zstd frame made the decoder panic. Lode reads data that the zstd compressor wrote with that decoder, and a read of such a frame now fails with an error.

---

## [0.20.0] - 2026-12-01

### Added

- **Inspection progress (experimental)**: `inspect.WithProgress(fn)` reports `VerifyDataset` progress as `inspect.ProgressEvent` values: phase starts and completions for discovery, metadata, and reconciliation, and step counts with their totals, where `inspect.UnknownTotal` marks an unknown total. The last event of each call that reads storage carries `StatusCompleted`, `StatusFailed`, or `StatusCanceled`. Delivery is synchronous and serialized, reads no storage, and leaves the report unchanged. `PUBLIC_API.md` § Inspection and Maintenance states the rule.
- **Migration progress (experimental)**: `maintain.WithProgress(fn)` reports `MigrateIndexFirst` progress: the scan, interrupted-expiry settlement, manifest promotion, reference backfill, activation, and marker publication. Writing steps count confirmed writes against planned totals, a dry run counts writes that would happen, and only a migration that returns no error ends `StatusCompleted`. `RecoverHead` rejects the option. `PUBLIC_API.md` § Inspection and Maintenance states the rule.

### Changed

- **The format `1.3.0` upgrade rule covers the first commit**: the rule required stopping older writers only before an in-place migration. A format `1.3.0` writer commits format `1.3.0` on its first write to an existing dataset, and operators cannot rely on Lode v0.18.7 or earlier to refuse that format. Every older process that can mutate the dataset, writer or maintenance, must now stop before the earlier of its first format `1.3.0` commit and its migration. `CONTRACT_LAYOUT.md` § Hive Partition Index Requirements states the rule.

### Known Limitations

- **Inspection and readers can disagree on completeness**: a migration interrupted after its activation commits and before `index-complete.json` exists leaves a dataset that `inspect.VerifyDataset` reports `IndexComplete`, because the committed head records a complete index. That report is structural. A Hive dataset's `IndexComplete` returns false until the marker exists, and the iterator of a partition-filtered `Manifests` call with `RequireComplete` yields `ErrIndexIncomplete` and stops. Running `maintain.MigrateIndexFirst` again writes the marker. `docs/BENCHMARKS.md` § Migration restart describes the state.
- **Inspection verifies no data object checksum**: `inspect.VerifyDataset` reads manifests, partition references, tombstones, and the index marker. A healthy report shows structural consistency, not the integrity of data object bytes.
- **Migration restart evidence covers local stores only**: a `maintain.MigrateIndexFirst` restart after an interruption at each publication boundary completes the migration on the memory and filesystem stores. No evidence yet covers those restarts on a remote object store.

### Upgrade Notes

- **From v0.18.7 or earlier**: the upgrade crosses manifest format `1.3.0`. For a dataset with standard internal names, before the earlier of the dataset's first format `1.3.0` commit and `maintain.MigrateIndexFirst`, stop and exclude every older process that can mutate it. Otherwise, leave the dataset untouched and commit to a new dataset. Preview the migration with `maintain.WithDryRun()`. Afterwards, confirm `inspect.VerifyDataset` reports `Healthy()` and `IndexComplete`, and that the dataset's `IndexComplete` returns true, before relying on `RequireComplete` listings. For custom internal names, follow `PUBLIC_API.md` § Upgrading a dataset with custom internal names.

---

## [0.19.0] - 2026-11-29

### Added

- **Index-first Hive partition references and completeness checks**: Hive commits under format `1.3.0` write immutable `partitions/<p>/segments/<id>/reference` objects before `CompareAndSwap`, and empty-born `1.3.0` Hive datasets persist `index-complete.json`. `IndexComplete(ctx)` reports whether the partition reference index covers all committed history, and `ManifestListOptions.RequireComplete` returns `ErrIndexIncomplete` on an unmigrated or regressed Hive dataset. Across `15,000`, `100,000`, and `1,000,000` snapshots, a cold read of a five-commit Hive run issues `1` `List` page, `13` `Get` calls, `1` `Exists` call, and `0` `expired/` listings. `CONTRACT_LAYOUT.md` and `CONTRACT_READ_API.md` state the rules.
- **Root-level prefetch concurrency cap**: `lode.WithMaxConcurrency(n)` bounds concurrent `Manifests` prefetch reads across every handle and view opened from a `Root` or `ReadRoot` (default `128`). `CONTRACT_READ_API.md` § Listing states the rule.
- **Dataset inspection and maintenance packages (experimental)**: `lode/inspect` adds read-only `VerifyDataset` (`WithFlatPaths`, `WithMaxConcurrency`) to audit head state, format versions, missing partition references, incomplete expiries, orphans, and protocol regressions. `lode/maintain` adds `MigrateIndexFirst` and `RecoverHead` (`WithDryRun`, `WithFlatPaths`, `WithMaxConcurrency`, `WithCodecDescription`, `WithTargetHead`, and retry options) to migrate legacy datasets to format `1.3.0` and repair uncommitted or missing head pointers. Both packages stay outside the v1.0 compatibility commitment until their stability gate passes (`V1_API_DECISIONS.md` D13).

### Changed

- **Manifest format `1.3.0`, publication protocols, and per-attempt commit staging**: Lode now writes `lode-manifest@1.3.0` with `PublicationProtocol` set to `"canonical-v1"` on unpartitioned datasets and `"index-first-v1"` on Hive datasets. Hive commits write one canonical manifest instead of post-CAS partition manifest copies. Every dataset commit stages an immutable attempt at `staged/<id>/<attempt>.json` before `CompareAndSwap`, and writers complete any pending head before advancing `latest`. Manifest decoding enforces strict allowlists on `schema_name`, `format_version`, `partitioner`, and `publication_protocol`, and writers re-verify head settings whenever `latest` advances. `CONTRACT_CORE.md`, `CONTRACT_LAYOUT.md`, and `CONTRACT_WRITE_API.md` state the rules.
- **Empty Hive partitions and subtree `Manifests` queries**: `Manifests` on a non-empty `PartitionPath` of an existing dataset now yields zero items without error when no snapshots match. Datasets with no committed snapshots still return `ErrNotFound`, and prefix `PartitionPath` queries match multi-key Hive subtrees without leaf segment directories. `CONTRACT_READ_API.md` § Listing states the rule.
- **Format `1.3.0` migration procedure**: Modern readers read `1.0.0`, `1.1.0`, and `1.2.0` datasets in place, and unmigrated Hive datasets report `IndexComplete` as `false`. Before running `maintain.MigrateIndexFirst` in place, operators must stop and exclude pre-`0.19.0` writers and maintenance processes. Otherwise, cut over to a new dataset ID. After migration, run `inspect.VerifyDataset` to confirm `Healthy()` and `IndexComplete`. Modern writers and `RequireComplete` readers fail closed if a pre-`1.3.0` head reappears. `CONTRACT_LAYOUT.md` states the rule.

### Fixed

- **Sub-minute orphan sweep fencing and staged reconciliation**: Writers check `aborted/<id>.json` after staging and before `CompareAndSwap` without a blind window, and keep their canonical manifest after winning `CompareAndSwap`. `Sweep` writes `aborted/<id>.json` before probing manifests and reclaims superseded staged attempts once `latest` moves past their expected parent. In-flight attempts matching `latest` stay protected in live and `DryRun` sweeps, and concurrent completion read errors propagate directly. `CONTRACT_RETENTION.md` § Unreferenced-Object Sweep states the rule.

---

## [0.18.7] - 2026-11-27

### Changed

- **A dry run reads the head once**: a dry `Expire` read `latest` before every candidate. It now reads it once for the call, and still validates every manifest and tombstone that it uses. A live run keeps every check before it deletes. `CONTRACT_RETENTION.md` § Dry Run and Accounting defines the preview, and `CONTRACT_COMPLEXITY.md` gives its cost.
- **Expiry reuses the copy behind a new tombstone**: `Expire` loaded a candidate's manifest to plan it, then read the same copy again to check its tombstone. When it builds a new tombstone from that copy, it now checks the copy it holds. It still checks every manifest path afresh under another run's tombstone, and its head checks are unchanged. On R2, a prune that previewed 685 snapshots spent about 105 seconds on the repeated reads.

---

## [0.18.6] - 2026-11-26

### Added

- **Manifests can load ahead**: `ManifestListOptions.Prefetch` lets `Manifests` load up to that many manifests ahead of the caller, concurrently. Read one at a time, 15,000 manifests on R2 took 43 minutes. For the same load outcomes, the order and the load errors match a lazy listing, though a load observes storage when it runs, and a cancelled caller receives the context error at its next advance. It loads nothing before `StartAfter` or beyond `Limit`, and finishes every load before returning. Zero, the default, keeps the lazy listing.

---

## [0.18.5] - 2026-11-25

### Fixed

- **A caller's `manifest.json` no longer blocks the first commit**: before a dataset's first commit, a writer took any file of that name for another layout's history and failed with `ErrSettingsMismatch`. Lode now ignores one outside a manifest directory without the schema name of a Lode manifest. `CONTRACT_WRITE_API.md` § Settings states the rule.
- **Cleanup behind a removal fence has a deadline**: a commit that met the fence could wait without end for the deletion of its staged copy. That deletion now has the ten-second deadline of the other cleanup behind the fence. `CONTRACT_WRITE_API.md` § Dataset Removal states the rule.
- **Histories with an old empty snapshot open again**: v0.9.0 recorded a write of no records with a null file list, and v0.18.0 to v0.18.4 refused that manifest. One such snapshot failed `Snapshots`, unfiltered listings, and expiry by date, and at the head it kept a writer from opening. Lode now reads it as a snapshot without objects. `CONTRACT_CORE.md` § Manifest Requirements states the rule.

---

## [0.18.4] - 2026-11-24

### Fixed

- **Concurrent writers wait for a pending winner**: a writer that lost the pointer swap failed with an uncertain commit while the winner had not yet persisted its manifest. `WithRetry` never retried that error. Such a writer now reads the missing ancestor again for about two seconds, so a commit that did not take effect becomes a conflict that `WithRetry` retries. An ancestor that stays missing, or that retention expired, still leaves the outcome uncertain, and the data stays. The fault dates from v0.18.0. `CONTRACT_CORE.md` § Head Pointer states the rule.
- **The source checksum names the archive**: the release's `.sha256` file named `dist/lode-vX.Y.Z.tar.gz`, so `sha256sum --check` failed beside a downloaded archive. It now names the archive alone.

---

## [0.18.3] - 2026-11-21

### Added

- **Writers can adopt the head's components**: `lode.WithRecordedComponents()` makes a writer handle take the compressor and checksum that the dataset's head records, including the staged manifest of an interrupted first commit. `WithCompressor` and `WithChecksum` then set the components of a dataset without a head, and otherwise only supply a custom component that the head names for writes. Reads still resolve each snapshot's components against them. A caller that sets defaults for new datasets no longer has to read the head itself. `CONTRACT_WRITE_API.md` § Settings states the rule.

### Changed

- **A custom checksum needs a name**: a writer or view opened with a custom `Checksum` whose `Name()` is empty fails with `ErrInvalidArgument`. A manifest records the checksum by name, so such a checksum wrote digests that no manifest named. `RemoveDataset` still ignores the checksum. `CONTRACT_LAYOUT.md` § Checksum states the rule.

---

## [0.18.2] - 2026-11-21

### Changed

- **The zstd compressor reuses its encoders**: `lode.Zstd()` keeps the encoders of finished streams for later streams, and each encoder runs on one goroutine. A stream of one kibibyte takes about 5 µs and 9 KB in place of 225 µs and 2.35 MB. A dataset that commits one small record at a time no longer pays for a new encoder on every write. A writer that `Close` returned refuses further writes. `docs/BENCHMARKS.md` records the measurements.

---

## [0.18.1] - 2026-11-20

### Fixed

- **Anchored views keep the paths of a format 1.1.0 manifest**: Lode v0.12.0 through v0.17.1 wrote format 1.1.0 manifests. A view that `WithAnchor` opens at such a snapshot now keeps the manifest's `paths` object, so `OpenDecompressed` accepts the manifest that `Snapshot` returns. The view's private copy dropped that object, and `OpenDecompressed` returned an invalid manifest error.

---

## [0.18.0] - 2026-11-20

### Added

- **`OpenDecompressed` on dataset handles and views**: `*Records[T]`, `*RecordView[T]`, `*Blobs`, and `*BlobView` now expose `OpenDecompressed(ctx, manifest, obj)` to stream decompressed object bytes in constant memory while verifying any recorded checksum at `io.EOF`.
- **Bundled checksums verify object bytes on read**: `lode.SHA256`, `lode.CRC32C`, and `lode.MD5` compute stored-byte digests. When a manifest records a checksum algorithm, `Read` verifies each object and returns `ErrChecksumMismatch` on any mismatch.
- **`Root.RemoveDataset` removes a dataset behind a pointer fence**: the method writes `lode:removed` to `latest` with `CompareAndSwap` and deletes the dataset's objects. Subsequent opens, reads, listings, and commits return `lode.ErrRemoved`.
- **Dataset prefix discovery**: S3 uses delimiter listing to retrieve child prefixes. Memory scans its keys, and the filesystem can traverse descendants.
- **`WithSync` flushes filesystem writes before publish**: `lode.FS` and `lode.NewFS` accept `FSOption` values. With `lode.WithSync`, the adapter syncs temporary files and parent directories for power-loss durability.
- **`NewMetadata` and `StatisticalStreamEncoder` expose metadata and stream stats**: `lode.NewMetadata` validates and encodes caller metadata values directly. `StatisticalStreamEncoder` lets streaming record encoders report `*ObjectStats` after `Close`.

### Changed

- **Handles use concrete pointers and format version `1.2.0`**: `Root` and `ReadRoot` return `*Records[T]`, `*Blobs`, `*RecordView[T]`, and `*BlobView`. Snapshots and manifests use `Snapshot`, `SnapshotID`, `ObjectRef`, `Manifest.Objects`, and `ObjectStats`, and read standard or flat `1.0.0` and `1.1.0` layouts in place. Custom internal names require migration as described in `PUBLIC_API.md`.
- **`Blobs.StreamWrite` streams from an `io.Reader` in one call**: the method reads until `io.EOF` and commits the snapshot. Uncompressed writes pass the reader directly to `Store.Put` without an `io.Pipe`.
- **`Parquet[T]` encodes Go structs and maps without shared state**: the generic constructor validates flat structs and `lode.D` maps against an explicit `ParquetSchema`. `StatisticalCodec[T].EncodeWithStats` returns `*ObjectStats` per call, so concurrent writers can share one codec.
- **`ListPartitions` and `WithAnchor` avoid redundant manifest reads**: `ListPartitions` returns `[]PartitionPath` from listed Hive manifest keys without fetching indexed manifests. `WithAnchor` retains its loaded manifest so reads can check the removal fence and canonical object existence before reusing it.
- **Store and compressor constructors use concise names**: compressors use `Uncompressed`, `Gzip`, and `Zstd`, and the S3 adapter uses `s3.New` and `s3.Bucket` with `lode.Prefixed`. `ListDatasets` returns an empty slice when no dataset exists, and `ErrNotPartitioned` replaces `ErrPartitionPrefixNotSupported`.
- **`Volume` aligns metadata, retry options, and block paths**: `Commit` accepts `any` JSON-object metadata as `lode.Metadata`, and `WithRetry` replaces `WithRetryCount`. `StageWriteAt` writes nonced `<offset>-<length>-<nonce>.bin` paths while reading legacy `<offset>-<length>.bin` blocks.

### Removed

- **Pre-v1 interfaces, two-step manifest listings, and path-segment options**: Lode removes `SnapshotReader`, `Retention`, `StreamWriter`, `ListManifests`, `GetManifest`, `PartitionRef`, `ManifestPaths`, and the eight per-directory `RootOption` functions. It also removes `WithPinnedSnapshot`, `ErrNoManifests`, `ErrNilIterator`, `s3.Config`, `s3.Factory`, `volume.Metadata`, and the `New*Compressor` and `NewMD5Checksum` names.

### Fixed

- **Canceled streaming writes report the cancellation**: When the caller cancels a streaming write while the store reads the upload, the error now matches `context.Canceled` as well as the store's closed-pipe error.

- **Streaming initialization failures cancel the upload**: When a compressor or stream encoder fails to initialize, `StreamWrite` cancels the pending upload and returns the constructor error without waiting for caller cancellation.

- **Manifest cleanup after removal**: Dataset and Volume commits and Hive `Sweep` repairs reconcile manifest writes that may have persisted despite a storage error. They preserve the storage error alongside `ErrRemoved` and check the fence and clean up within a bounded context after caller cancellation. Volume reads report `ErrRemoved` when removal deleted a referenced block. If the removal fence check fails, they return that error with the missing block error.

- **Parquet timestamp bounds and nil byte slices**: `Parquet` rejects timestamps outside the signed `int64` nanosecond range with `ErrSchemaViolation`. Map records encode nil byte slices as null and increment `NullCount`.

- **Commits, streaming writes, Volume checksums, and retention visibility**: Commits and `Sweep` check the removal fence after publishing manifests and delete late writes. Stream encoders start after the pipe reader and close cleanly. `Volume` commits reject parent checksum mismatches and nil block readers. Listings skip expired partition manifests, and `CommitLoop` avoids retry-count overflow.

- **Single-process CAS recovery and store path checks**: `SingleProcess` journals the prior value before replacement, holds the read lock during `ReadAt`, and rejects typed-nil stores. `FS` honors context deadlines during lock waits, ignores directories on object reads, lists intermediate `.lode-tmp-` prefixes, and resolves root paths. All adapters reject rooted, empty, and dot-segment keys and prefixes.

- **Single-process journal recovery and cancellation**: Journal-backed readers follow the target after CAS recovery. A failed journal deletion leaves the current target readable. CAS and Delete honor cancellation while waiting for the lock, and CAS preserves the prior value if canceled before writing the replacement.

- **Commit ancestry after a lost CAS response**: Writers follow persisted parent links when a concurrent writer has advanced the head. A confirmed ancestor keeps its original parent. An incomplete or cyclic chain leaves the attempt uncertain and preserves its staged data.

- **Parquet projection and timestamps**: External files can contain extra nested columns. The decoder maps requested fields to physical leaves and honors UTC timestamp units.

- **Snapshot inventory checks**: Decompressed reads use the checksum recorded in the snapshot and reject paths absent from its inventory. Format 1.2.0 ignores the obsolete manifest fields for files and paths.
- **Filesystem listing cancellation**: Prefix scans check for cancellation while traversing child directories.

- **Stream cleanup and filesystem cancellation**: `Records.StreamWrite` and `Blobs.StreamWrite` now delete uncommitted data objects with a detached bounded context when commit cancellation occurs, and the filesystem store checks `ctx.Err()` before and during directory listings.
- **Aborted Volume staging no longer blocks retries on the same range**: `StageWriteAt` adds a random nonce to each block path. An uncommitted block no longer causes a later write at the same offset and length to return `ErrPathExists`.
- **Parquet preserves column order, validates decode schemas, and omits non-finite stats**: `Parquet` rejects empty schemas, writes columns in declared order, and validates physical columns by name in `Decode`. Column stats normalize Go types and omit `NaN`, `+Inf`, and `-Inf` so commits always marshal cleanly.
- **Hot-path reads validate manifests and enforce object path scope**: `Latest`, `Snapshot`, `Snapshots`, and `Read` validate every manifest and check `DatasetID` and `SnapshotID`. `Blobs.Read`, `Records.Read`, and `volume` manifest loads reject object paths outside their snapshot or container.
- **S3 conditional writes and Volume options**: S3 preserves unconfirmed upload conflicts. Commits publish their original manifest when the pointer confirms an applied conditional write. `volume.New` and `volume.Remove` reject `nil` options and typed-nil stores, and `NewMetadata` coalesces typed-nil maps and struct pointers to `{}`.

---

## [0.17.1] - 2026-11-12

### Fixed

- **A retried upload no longer fails as another writer's**: when the S3 adapter's conditional `PutObject` meets a refusal because the path exists, the adapter reads the object's length and ETag. It returns success when they equal the payload's length and MD5. The SDK retries a request whose response the network lost, and the retry met the object the first attempt stored, so a `Put` that had succeeded returned `ErrPathExists`. A multipart ETag never matches. `CONTRACT_STORAGE.md` § `Put` states the rule.

---

## [0.17.0] - 2026-11-06

### Added

- **A view accepts `WithLayout`**: the option now has the type `ComponentOption`, which both writers and views accept. With this option, a view reads manifests only from its layout's manifest directory, so a Hive view reads the head's manifest with one store read in place of two. Opening the view returns `ErrSettingsMismatch` when the view's snapshot records a layout other than the option's. A manifest of format version 1.0.0 records no partition keys. For such a manifest, a Hive view, like a writer, verifies the layout's keys against the partition paths.

---

## [0.16.0] - 2026-11-05

### Added

- **`WithPinnedSnapshot` selects the snapshot at which a view opens**: a view opened with this option reads the named snapshot's canonical manifest in place of the pointer and the head. The view checks its codec and the root's path names against that manifest. A reader that holds a snapshot ID therefore opens the view and loads the snapshot with three store reads in place of four. Opening a view at an expired snapshot returns `ErrSnapshotExpired`.
- **`volume.Reader.ReaderAt` reads a snapshot without reloading its manifest**: this method loads a snapshot's manifest once and returns a `SnapshotReaderAt`, an `io.ReaderAt` whose reads fetch block data only. `ReadAt` loads the manifest on every call. A caller that reads a snapshot in several ranges therefore saves one store read for each range after the first. The reader's `Blocks` returns a copy of the committed blocks. A type that implements `volume.Reader` outside Lode must add the method.

### Fixed

- **A write that races a dataset's first commit no longer returns `ErrSnapshotConflict`**: a writer checks its settings against the head's canonical manifest and then against the staged copy of that manifest. The first commit could persist the manifest after the first read and remove the copy before the second, so neither read found a manifest. The writer then listed the manifests, and when the listing omitted the new manifest, the writer returned the error. The writer now reads the canonical manifest again before it lists the manifests.
- **Two abandoned commits no longer leave a dataset that no writer can open**: a writer that adopted a pending first commit staged nothing for its own commit. That writer could also terminate between its pointer update and its manifest write. Then no manifest recorded the dataset's settings, and every writer returned `ErrSnapshotConflict` until an operator repaired the pointer. A writer that adopts a pending first commit now stages each of its commits until one of those commits persists a canonical manifest.

---

## [0.15.0] - 2026-11-03

### Added

- **`Manifests` reads a partition's manifests once**: this method on every dataset handle and view yields the references that `ListManifests` returns, each with the manifest that the listing loaded and validated. A caller that reads the manifests no longer loads each one a second time with `GetManifest`. Reading 72 snapshots now takes 144 store reads, whereas `ListManifests` and `GetManifest` take 216. A type that implements `SnapshotReader` outside Lode, such as a test double, must add the method.

---

## [0.14.0] - 2026-11-01

### Added

- **`volume.Head`**: this function returns the snapshot ID that a volume's head pointer names, without the total length that `volume.New` needs. A caller that knows a volume's ID but not its length can therefore date the volume's last commit, a pending commit included. `Head` never writes. It returns `ErrNoSnapshots` for a volume with no commit, `volume.ErrRemoved` for a removed one, and `ErrHeadUncommitted` when the pointer is absent beside manifests.

### Fixed

- **A Volume commit retried after a failed manifest write succeeds**: a commit that advanced the pointer and failed to persist its manifest left a pending snapshot that already held the blocks. A retry of that commit returned `ErrInvalidArgument` for a commit without new blocks, from every handle. `Commit` now completes the pending commit from its staged copy and returns its snapshot. The handle whose manifest write failed now reads the head from storage at its next commit and succeeds. Before, that commit returned `ErrSnapshotConflict`.

---

## [0.13.0] - 2026-11-01

### Added

- **`lode.Prefixed`**: this factory wraps another factory's store so that every object lives under a prefix, on any backend. A dataset or a volume therefore sits at a location of the caller's choice in a store the caller already holds. The store refuses a key that would leave the prefix with `ErrInvalidPath`, and the factory refuses a prefix outside the root with `ErrInvalidArgument`.
- **Volume removal**: `volume.Remove` removes a volume with its data, and the volume stays removed. `Latest` and `Commit` on any handle of the volume return the new `volume.ErrRemoved`, and a second call completes an interrupted removal. `Remove` returns `ErrHeadUncommitted` while the head it fenced has no manifest, pending or abandoned, and `ErrSnapshotConflict` when a commit races it and `WithRetryCount` runs out of retries, and in both cases it deletes nothing.

### Fixed

- **Commits succeed on Hetzner Object Storage**: the S3 adapter sends `If-Match` with the ETag's bare value. Hetzner refuses the quoted form that S3 returns with 412 even when the ETag matches, so every `CompareAndSwap` that replaced an object, and with it every commit after a dataset's first, returned `ErrSnapshotConflict` there. AWS S3 and Cloudflare R2 accept both forms. The adapter's documentation also records that Hetzner ignores `If-None-Match` on `CompleteMultipartUpload`, so a `Put` above 5 GB there has only the preliminary existence check.

---

## [0.12.2] - 2026-10-28

### Fixed

- **A JSON Lines record of any length decodes**: the JSONL codec's `Decode` grows its buffer to the longest line in the file, with no ceiling of its own. Earlier releases refused a line longer than 10 MiB with `bufio.Scanner: token too long`, while `Encode` wrote lines of any length. A dataset could therefore hold a record that its view could not return, such as an 8 MiB blob encoded as base64 inside one record. The read contract now states that `Decode` returns every record that `Encode` wrote.

---

## [0.12.1] - 2026-10-25

### Changed

- **Documentation by audience**: the guides for readers are in `docs/guides/`, including a new guide to usage pitfalls. Plans and readiness records are in `docs/plans/`, and conventions for maintainers are in `docs/maintainers/`. Each contract's title takes the form "Lode X Contract", and each reference to another document is a link. Pithecene publishes the guides, the public API reference, and the contracts at [pithecene.sh/docs/lode](https://pithecene.sh/docs/lode).

### Security

- **A snapshot ID can no longer reach another dataset**: `Snapshot`, `Read`, and `GetManifest` return `ErrNotFound` for a snapshot ID that is not one path segment, because no snapshot has such an ID. In earlier releases, Lode cleaned the paths that it built from the ID, so the handle of the dataset `a`, given an ID such as `../../b/snapshots/<id>`, read the dataset `b`. Volume's `Snapshot` and `ReadAt` apply the same rule.
- **A volume ID must be one path segment**: `volume.New` returns `ErrInvalidArgument` for an empty ID, the ID `.` or `..`, an ID with `/` or a backslash, and an ID beginning with `.lode-tmp-`. Lode checks a dataset ID in the same way. Earlier releases cleaned the paths that Lode built from an ID, so an ID such as `../datasets/events` addressed objects outside the volume's directory, including a dataset's pointer. An ID such as `a/data` addressed the objects of the volume `a`.
- **A compressor's extension must not contain `/` or a backslash**: `WithCompressor` on a writer returns `ErrInvalidArgument` for such an extension. A writer appends the extension to each data file's name, so in earlier releases an extension such as `/../x` placed data files outside the snapshot's directory.

### Upgrade Notes

- **Volume IDs**: open a volume under an ID that is one path segment. A volume persisted under an ID that contains `/` no longer opens.
- **Custom compressors**: give a compressor an extension without `/` or a backslash.

---

## [0.12.0] - 2026-10-23

### Breaking Changes

- **Every writer must share the dataset's settings**: before its first commit, a writer compares its settings with those the dataset's head manifest records. A writer's settings are its codec, the codec's description, its compressor, its checksum, its partitioner and Hive keys, and its path names. A writer whose settings differ returns the new `ErrSettingsMismatch`. For a dataset whose manifests predate this release, the first write verifies the Hive keys against the partition paths.
- **A new construction and record API**: a root opens datasets, each codec determines its record type, and blobs have their own handle. A reader opens a view that takes the layout, codec name, and compressor from the dataset's manifests. Persisted data is unchanged: a dataset written by an earlier release opens under the default path names.

  | Before | After |
  |---|---|
  | `NewDataset(id, factory, WithCodec(c), ...)` | `Open(factory).Records(ctx, id, c, ...)`, a `Records[T]` |
  | `NewDataset(id, factory)` (no codec) | `Open(factory).Blobs(ctx, id, ...)`, a `Blobs` |
  | `NewDatasetReader(factory)` | `OpenReadOnly(factory).Records(ctx, id, c)` or `.Blobs(ctx, id)`, a view |
  | `ds.Write(ctx, []any{...}, Metadata{...})` | `records.Write(ctx, []T{...}, metadata)` or `blobs.Write(ctx, []byte, metadata)` |
  | `ds.StreamWriteRecords(ctx, RecordIterator, ...)` | `records.StreamWrite(ctx, iter.Seq2[T, error], ...)` |
  | `ds.StreamWrite(ctx, ...)` | `blobs.StreamWrite(ctx, ...)` |
  | `DatasetReader.ListDatasets` | `Root.ListDatasets`, `ReadRoot.ListDatasets` |
  | `NewFSFactory`, `NewMemoryFactory`, `StoreFactory` | `FS`, `Memory`, `Factory[S]`, and `Use(store)` for a store already held |
  | `NewJSONLCodec()`, `NewParquetCodec(schema, ...)` | `JSONL[T]()`, `Parquet(schema, ...)`. An invalid Parquet schema fails when a handle opens |
  | `Codec`, `StreamingRecordCodec`, `RecordStreamEncoder` | `Codec[T]`, `StreamingCodec[T]`, `StreamEncoder[T]` |
  | `StatisticalStreamEncoder` | `StatisticalCodec`, implemented by codecs and by stream encoders |
  | `NewDefaultLayout()`, `NewHiveLayout(keys...)`, `WithHiveLayout(keys...)` | `WithLayout(Unpartitioned())`, `WithLayout(Hive(keys...).By(fn))` |
  | `NewFlatLayout()` | `Open(factory, WithFlatPaths())` |
  | `WithRetryCount` | `WithRetry` |
  | `Option` | `RootOption`, `DatasetOption`, `ViewOption`, and `ComponentOption` (`WithCompressor`, `WithChecksum`) |
  | `Metadata` (`map[string]any`) | any value that encodes as a JSON object, read back with `snap.Metadata.Decode(&v)` |
  | `R(...)` returns `[]any` | `R(...)` returns `[]D`, the records of a `Records[D]` |
  | `snap.Manifest.Files` | `snap.Files` (`DatasetSnapshot` embeds `*Manifest`) |
  | `ObjectRef.Dataset` | removed: a handle's `OpenObject` reads within its own dataset |
  | `ErrCodecConfigured`, `ErrOptionNotValidForDataset`, `ErrOptionNotValidForDatasetReader` | removed: these misuses no longer compile |
- **`Codec` gains `Describe`**: a custom codec returns its configuration in a canonical form, or `""` when it has none.
- **Volume takes the new factory type**: `volume.New` takes a `lode.Factory[lode.RangeStore]`, and Volume metadata is `volume.Metadata`.
- **Range reads are an optional capability**: `ReadRange` and `ReaderAt` move from `ObjectStore` to the new `RangeReader` interface. An adapter that cannot read ranges omits them instead of returning `ErrRangeReadNotSupported`, and a handle's `ReaderAt` returns that error for such a store. `RangeStore` is a `Store` that reads ranges: `NewFS` and `NewMemory` return one, `FS`, `Memory`, and `s3.Factory` are factories of one, and `volume.New` takes one, so passing a store without range reads does not compile. Code that called `ReadRange` on a `Store` it built holds a `RangeStore` instead.
- **Typed partition paths**: the `ListManifests` parameter, `PartitionRef.Path`, `ManifestRef.Partition`, and `PartitionListOptions.StartAfter` are a `PartitionPath`, built with `ParsePartitionPath` (which returns `ErrInvalidPath` for a path that is not canonical) or taken from a listing. Code passes `lode.PartitionPath{}` where it formerly passed `""`, and it calls `String()` where it needs a string. A `PartitionPath` encodes as its string in text and therefore in JSON. For a manifest that names a noncanonical partition, a listing reports `ErrManifestInvalid`. `PartitionListOptions.Prefix` remains a string.
- **The S3 test double is no longer exported**: `s3.MockS3Client` and `s3.NewMockS3Client` exist only in the adapter's tests. A test that needs an in-memory S3 can copy the double or target an emulator such as LocalStack or MinIO.
- **A dataset ID must be one path segment**: Lode rejects with `ErrInvalidArgument` an ID that is empty, is `.` or `..`, contains `/` or a backslash, or begins with `.lode-tmp-`. `=` remains permitted.

### Added

- **Manifest format 1.1.0**: the manifest records `codec_description`, `partition_keys`, and `paths`, and therefore persists every setting that a writer must share.
- **Path names**: root options name the directories and files within a dataset's paths: `WithDatasetsDir`, `WithSnapshotsDir`, `WithPartitionsDir`, `WithSegmentsDir`, `WithManifestFile`, `WithDataDir`, `WithExpiredDir`, `WithStagedDir`, and `WithFlatPaths`. A root without them uses the default names.
- **S3 factory**: `s3.Factory` returns the factory of an S3 store, for `Open`.
- **`ErrReadOnly`**: this error reports a write through a read-only root's store.
- **Settings checked at open**: opening a writer checks its settings against the dataset's head, so a misconfigured writer fails when it opens rather than at its first commit.
- **`Sweep` restores partition indexes**: on a Hive dataset, a writer could terminate after its commit was complete but before persisting its partition manifests. The resulting snapshot was invisible to listings filtered by partition and to `Expire` by `Partition`. `Sweep` now copies the canonical manifest to each missing partition path once the snapshot is older than the grace period, and it reports that snapshot in the new `SweepReport.Reindexed`.
- **Staged first manifest**: a dataset's first commit stages a copy of its manifest at `<dataset dir>/staged/<snapshot_id>.json` before it advances the pointer, and it removes the staged copy afterward. A writer can therefore check its settings against the staged manifest while the first commit is pending.

### Changed

- **Error messages name their source once**: a message begins with the prefix of the component in which the failure originated. When Lode wraps one of its own errors, it adds context without repeating a prefix, so a message no longer reads `lode: failed to write data: lode: …`. Filesystem messages begin with `fs:`, in-memory messages with `memory:`, and the messages of `ErrSchemaViolation` and `ErrInvalidFormat` no longer begin with `parquet:`. Matching under `errors.Is` and `errors.As` is unchanged. Code that matches message text may need to change (CONTRACT_ERRORS §Error Messages).

### Fixed

- **Unfiltered Hive listings report every committed snapshot**: `ListManifests` and `ListPartitions` without a partition filter omitted a snapshot that had no partition manifest. Such a snapshot arose when its writer terminated after the commit was complete, or when the snapshot had no files. The listings now report such a snapshot through its canonical manifest, under the dataset root. A listing filtered by partition still reflects only the partition manifests that exist.

### Upgrade Notes

- **Construction and records**: replace each name according to the table under Breaking Changes.
- **Writer settings**: open every writer of a dataset with the codec, compressor, checksum, partitioner, Hive keys, and path names that the dataset's head manifest records. A writer with other settings fails with `ErrSettingsMismatch`.
- **Custom codecs**: implement `Describe`, which returns the codec's configuration in a canonical form, or `""` when the codec has none.
- **Custom store adapters**: move `ReadRange` and `ReaderAt` to the `RangeReader` interface, or omit them when the backend cannot read ranges.
- **Volume**: pass a `lode.Factory[lode.RangeStore]` to `volume.New`, and use `volume.Metadata` for Volume metadata.
- **Partition paths**: pass `lode.PartitionPath{}` where the code formerly passed `""`, build a path with `ParsePartitionPath`, and call `String()` where the code needs a string.
- **Dataset IDs**: use an ID of one path segment that does not begin with `.lode-tmp-`.
- **Tests that used the S3 double**: copy the double from the adapter's tests, or target an emulator such as LocalStack or MinIO.
- **Error text**: check code that matches message text against the new wording.
- **No data migration required**: a dataset written by an earlier release opens under the default path names. Tests confirm that fixtures written by v0.11.0 remain usable: Lode reads every fixture dataset and the volume, commits to the record datasets and the volume, and lists, expires, and sweeps the Hive dataset.

---

## [0.11.0] - 2026-10-22

### Breaking Changes

- **Every `Store` must implement `CompareAndSwap`**: `Store` now combines `ObjectStore` with `ConditionalWriter`, and this release removes the Delete+Put pointer update, which could fork a history under concurrent writers. For an adapter without a conditional write, `lode.SingleProcess` supplies one, provided that every writer runs in one process and uses the same wrapped store. On platforms without file locks, such as Plan 9, the filesystem store's `CompareAndSwap` returns an error that matches `errors.ErrUnsupported`.
- **`Store.Get` must return `ErrNotFound` for a missing path**: Lode now distinguishes an absent object from a failed read. The bundled adapters already comply.
- **Go 1.27.3 is the minimum Go version**: Go 1.25 no longer receives security fixes.
- **The module path is `github.com/pithecene/lode`**: it replaces `github.com/pithecene-io/lode`, under which releases up to v0.10.0 remain available.
- **Volume moved to the experimental package `lode/volume`**: Volume is outside the v1.0 compatibility promise, and its names drop the prefix that the package name supplies.

  | Before (`lode`) | After (`volume`) |
  |---|---|
  | `NewVolume` | `New` |
  | `Volume`, `VolumeWriter`, `VolumeReader` | `Volume`, `Writer`, `Reader` |
  | `VolumeID`, `VolumeSnapshotID` | `ID`, `SnapshotID` |
  | `VolumeSnapshot`, `VolumeManifest` | `Snapshot`, `Manifest` |
  | `BlockRef`, `ErrRangeMissing`, `ErrOverlappingBlocks` | unchanged |
  | `lode.WithChecksum`, `lode.WithRetry*` | `volume.WithChecksum`, `volume.WithRetry*` |

  Volume has its own `Option` type, and this release removes `ErrOptionNotValidForVolume`.

### Added

- **Snapshot expiry**: `Dataset.Expire` removes the snapshots selected by ID, by partition (on Hive layouts), or by age, and `DryRun` previews the result. `Expire` never expires the head, and it retains a snapshot with files outside the selected partition and reports that snapshot in `ExpireReport.Mixed`. Reading an expired snapshot returns the new `ErrSnapshotExpired`, which also matches `ErrNotFound`. The new `ErrHeadUncommitted` reports that expiry cannot proceed because the head is uncommitted or because the dataset holds snapshots without a `latest` pointer. Any commit creates the pointer. ([#174](https://github.com/pithecene/lode/issues/174))
- **Sweep of unreferenced objects**: `Dataset.Sweep` completes interrupted expiries and, once an uncommitted snapshot is older than a grace period, reclaims its data. ([#174](https://github.com/pithecene/lode/issues/174))
- **`lode.SingleProcess`**: this wrapper adds `CompareAndSwap` to a store without a conditional write by serializing its calls under an in-process lock. The wrapper serializes writers only if they use the same returned store, and it does not coordinate writers in other processes.
- **Concurrent writers on Windows**: the filesystem store implements `CompareAndSwap` on Windows, so several processes may write to one dataset or volume.
- **Documentation**: `CONTRACT_RETENTION.md`, the guides in `docs/guides/`, the example `examples/retention/`, and a security policy in `SECURITY.md`.

### Changed

- **Fewer S3 requests per commit**: a dataset's first commit issues five requests rather than six. Each later commit through the same store, from the third on, issues three rather than four.
- **Fewer allocations**: the JSON Lines decoder no longer allocates 64 KiB for every file, so a read of a small file allocates 88 percent fewer bytes, and writes and reads allocate fewer objects.
- **Snapshot IDs include a random suffix**: an ID has the form `<instant>-<nonce>`, so Lode no longer issues the same ID twice when the clock repeats a reading. IDs remain ordered by instant, and earlier IDs remain valid.
- **Listings tolerate concurrent deletion**: `Snapshots`, `Latest`, `ListManifests`, and `ListPartitions` omit a manifest that another caller deletes during the listing instead of failing.
- **`s3.MockS3Client` behaves more like S3**: it returns an ETag derived from the content and rejects part numbers outside 1–10,000.

### Fixed

- **A history no longer forks around an uncommitted head** ([#208](https://github.com/pithecene/lode/issues/208)): a commit adopts as its parent the snapshot that the `latest` pointer names, even before the store persists that snapshot's manifest. `Latest` no longer replaces the pointer, and it returns a failed read of the head instead of treating the head as absent. The former behavior of these two code paths caused the only fork observed in production under compare-and-swap commits.
- **An abandoned Volume commit no longer stalls the volume**: a commit persists a staged copy of its manifest before it advances the pointer, so the next commit can adopt a parent whose writer terminated. Each commit makes two more store calls, to persist and then remove the staged copy.
- **The filesystem store publishes objects atomically**: a concurrent reader can no longer open an empty object. The filesystem store now requires hard links, and every store rejects a key whose final segment begins with `.lode-tmp-`.
- **A stream write retains the data of a snapshot that may be visible**: after a manifest write fails, the writer deletes the data object only if the store cannot have persisted the manifest. If the commit failed, `Dataset.Sweep` reclaims the retained object. If the store persisted the manifest, the snapshot is live and its data remains.
- **S3 `CompareAndSwap` reports a concurrently deleted object as a conflict**: it returns `ErrSnapshotConflict`, which a commit configured with `WithRetryCount` retries.
- **The filesystem store rejects a path that begins with `/` on Windows**: it returns `ErrInvalidPath`, as on other platforms.

### Security

- **Dependencies**: Lode upgrades `github.com/klauspost/compress` to v1.18.7, which resolves GHSA-259r-337f-4rfw.
- **Go 1.27.3**: a program rebuilt with it includes the standard-library security fixes of Go 1.27.2 and 1.27.3.

### Upgrade Notes

- **Module path**: replace `github.com/pithecene-io/lode` with `github.com/pithecene/lode` in imports and in `go.mod`.
- **Custom store adapters**: implement `CompareAndSwap`, or wrap the adapter with `lode.SingleProcess` when every writer runs in one process and uses the same wrapped store, and return `ErrNotFound` from `Get` for a missing path.
- **Volume**: import `github.com/pithecene/lode/lode/volume` and rename according to the table under Breaking Changes.
- **Snapshot IDs**: code that parsed an ID as an integer must treat it as an opaque string.
- **No data migration required**: the storage layout and the manifest format are unchanged.

---

## [0.10.0] - 2026-10-19

### Added

- **Listing filters and cursors**: `PartitionListOptions.Prefix` narrows `ListPartitions` to a partition-path prefix, and `StartAfter` on `DatasetListOptions`, `PartitionListOptions`, and `ManifestListOptions` resumes a listing after a previous result. The new `ErrPartitionPrefixNotSupported` reports `Prefix` on a layout without partitions. ([#175](https://github.com/pithecene/lode/issues/175))
- **`ErrInvalidArgument`**: Lode returns an error that matches `ErrInvalidArgument` for every caller-supplied value that it refuses, and the message still names the value. Such values include a nil factory, an out-of-range retry option, and a blob write without exactly one `[]byte`. Constructors validate their options before they call the store factory.

### Changed

- **Sorted listings**: on every store, `ListDatasets` and `ListPartitions` return IDs and paths, respectively, in lexicographic order, and `ListManifests` returns references ordered by partition and then by ID. `Limit` applies after sorting.
- **Error messages**: errors that match `ErrInvalidArgument` begin `lode: invalid argument:`, and `ErrInvalidPath` reads `invalid path`. Two Dataset read failures add one level of context, and four Volume read failures omit the word `volume`, so that `failed to list volume snapshots` becomes `failed to list snapshots`. Classification with `errors.Is` is unchanged.

### Fixed

- **Backslashes in keys**: every store rejects a key or prefix that contains `\` with `ErrInvalidPath` on every platform, and `s3.New` applies the rule to `Config.Prefix`.
- **Filesystem listing by prefix**: the filesystem store treated a prefix as a directory, so a partial final segment such as `day=2024-01` listed nothing. It now matches a string prefix, matching the other stores.
- **A failed `Put` leaves no partial object**: the filesystem store left a partial object when the reader failed during the copy. It now removes the object.
- **Stream writes no longer hang on a failed `Put`**: when a store's `Put` failed before it read the whole stream, `StreamWrite` and `StreamWriteRecords` blocked indefinitely. They now return the error.
- **Filesystem `ReadRange` allocation**: a range that extends far beyond the end of a file no longer allocates the full requested length.

### Upgrade Notes

- **Error text**: check code that matches error messages against the new wording. Matching with `errors.Is` is unaffected.
- **Pagination**: check code that relied on the store's listing order, because every store now sorts its listings and `Limit` applies after sorting.
- **Backslashes**: every store now returns `ErrInvalidPath` for a key or prefix that contains `\`.
- **No data migration required**: the storage layout and the manifest format are unchanged.

---

## [0.9.1] - 2026-10-18

### Added

- **Retry observer**: On Datasets and Volumes, `WithRetryObserver(fn)` registers a function that Lode calls before the backoff of each commit retry, so that a caller can count retries in a metric. ([#171](https://github.com/pithecene/lode/pull/171), closes [#169](https://github.com/pithecene/lode/issues/169))

### Security

- **AWS SDK**: Lode upgrades `github.com/aws/aws-sdk-go-v2/service/s3` to v1.97.3 and `aws/protocol/eventstream` to v1.7.8, which resolve a denial-of-service advisory in the EventStream decoder. ([#170](https://github.com/pithecene/lode/pull/170))

### Upgrade Notes

- **No action required**: `WithRetryObserver` takes effect only when `WithRetryCount` is greater than zero, and the storage layout and the manifest format are unchanged.

---

## [0.9.0] - 2026-03-08

### Breaking Changes

- **The removal of `VolumeOption`**: `NewVolume` takes the `Option` type that `NewDataset` and `NewDatasetReader` take, and an option that does not apply to a Volume returns the new `ErrOptionNotValidForVolume`. ([#164](https://github.com/pithecene/lode/pull/164))
- **The removal of `WithVolumeChecksum`**: a Volume takes `WithChecksum`, matching a Dataset.

### Added

- **Retry on conflict**: `WithRetryCount(n)` retries a commit that fails with `ErrSnapshotConflict` up to `n` times, on Datasets and Volumes. The commit writes the data files once, and a retry repeats only the manifest write and the pointer update. `WithRetryBaseDelay`, `WithRetryMaxDelay`, and `WithRetryJitter` configure the exponential backoff, whose defaults are a base delay of 10 ms, a maximum of 2 s, and full jitter. ([#164](https://github.com/pithecene/lode/pull/164), closes [#163](https://github.com/pithecene/lode/issues/163))

### Upgrade Notes

- **Renames**: replace `lode.VolumeOption` with `lode.Option` and `lode.WithVolumeChecksum` with `lode.WithChecksum`.
- **Retry is opt-in**: without `WithRetryCount`, Lode does not retry a commit, as before.
- **No data migration required**: the storage layout and the manifest format are unchanged.

---

## [0.8.0] - 2026-02-24

### Added

- **Optimistic concurrency**: the new `ConditionalWriter` interface provides `CompareAndSwap`. The memory and S3 stores implement the interface, and the filesystem store implements it on Unix. When a store implements `ConditionalWriter`, a Dataset or Volume commit advances the `latest` pointer through `CompareAndSwap`, so a concurrent commit fails with the new `ErrSnapshotConflict` instead of replacing the head. Other stores update the pointer with `Delete` and `Put`, and this update supports only one writer. ([#134](https://github.com/pithecene/lode/pull/134), [#135](https://github.com/pithecene/lode/pull/135))
- **Examples**: `examples/optimistic_concurrency/` shows conflict detection and retry, and `examples/vector_artifacts/` shows embeddings, indices, and active pointers. ([#135](https://github.com/pithecene/lode/pull/135), [#138](https://github.com/pithecene/lode/pull/138))

### Changed

- **The S3 adapter is no longer experimental**. ([#154](https://github.com/pithecene/lode/pull/154))

### Fixed

- **Windows builds**: the module builds on Windows, where the filesystem store does not implement `CompareAndSwap`. ([#149](https://github.com/pithecene/lode/pull/149))

### Upgrade Notes

- **No configuration required**: a commit uses `CompareAndSwap` whenever the store implements `ConditionalWriter`.
- **Concurrent writers**: handle `ErrSnapshotConflict` by reading `Latest`, merging, and committing again.
- **No data migration required**: the storage layout and the manifest format are unchanged.

---

## [0.7.4] - 2026-02-12

### Changed

- **Faster Volume reads and partition listings**: a Volume sorts its blocks once, when it loads a manifest, instead of on every read. `ListPartitions` reads each manifest once instead of twice, and the filesystem store lists without a `Stat` call per entry. ([#130](https://github.com/pithecene/lode/pull/130))
- **Documented costs**: `CONTRACT_COMPLEXITY.md` states the store calls, memory, and CPU of every public operation. ([#129](https://github.com/pithecene/lode/pull/129))

### Upgrade Notes

- **No action required**: the API, the storage layout, and the manifest format are unchanged.

---

## [0.7.3] - 2026-02-12

### Fixed

- **`Latest` no longer reads every manifest**: Datasets and Volumes persist a `latest` pointer that names the newest snapshot, so `Latest` makes two `Get` calls on a cold start. It formerly read every manifest, which took about thirty minutes for 5,800 manifests on Cloudflare R2. Without a pointer, `Latest` lists the manifests and reads only the newest. ([#127](https://github.com/pithecene/lode/pull/127), closes [#118](https://github.com/pithecene/lode/issues/118), [#119](https://github.com/pithecene/lode/issues/119), [#122](https://github.com/pithecene/lode/issues/122))
- **`Snapshot` no longer scans partitions on Hive layouts**: each commit also persists the manifest at a path outside the partitions, so `Snapshot` reads one object. For snapshots written before 0.7.3, `Snapshot` scans the partitions. ([#127](https://github.com/pithecene/lode/pull/127), closes [#121](https://github.com/pithecene/lode/issues/121))
- **`ListManifests` and `ListPartitions` no longer read manifests**: they derive snapshot IDs and partition paths from the listed paths. ([#127](https://github.com/pithecene/lode/pull/127), closes [#124](https://github.com/pithecene/lode/issues/124), [#125](https://github.com/pithecene/lode/issues/125))
- **Faster Volume reads and commits**: `ReadAt` finds blocks by binary search, and `Commit` merges new blocks into the sorted blocks instead of sorting them all. ([#127](https://github.com/pithecene/lode/pull/127), closes [#123](https://github.com/pithecene/lode/issues/123), [#126](https://github.com/pithecene/lode/issues/126))

### Upgrade Notes

- **No action required**: Lode reads datasets and volumes written by earlier releases as before. The first commit after the upgrade creates the `latest` pointer.

---

## [0.7.2] - 2026-02-09

### Breaking Changes

- **The module path is `github.com/pithecene-io/lode`**: it replaces `github.com/justapithecus/lode`.

### Upgrade Notes

- **Module path**: replace `github.com/justapithecus/lode` with `github.com/pithecene-io/lode` in imports and in `go.mod`. The API and behavior are unchanged.

---

## [0.7.1] - 2026-02-09

### Fixed

- **Sequential writes no longer slow down as a dataset grows**: `Write`, `StreamWrite`, and `StreamWriteRecords` read every manifest to find the parent snapshot on every call. On a remote store, each write therefore took longer than the last, and forty writes took about forty minutes. A dataset now retains its last commit, so only its first write looks up the parent. ([#109](https://github.com/pithecene/lode/pull/109), closes [#108](https://github.com/pithecene/lode/issues/108))

### Upgrade Notes

- **No action required**: the API, the storage layout, and the manifest format are unchanged.

---

## [0.7.0] - 2026-02-07

### Added

- **Per-file column statistics**: a codec that implements the new `StatisticalCodec` or `StatisticalStreamEncoder` interface reports statistics for each file. Lode persists these statistics on each file's `FileRef` as the new `FileStats` and `ColumnStats` types: minimum, maximum, null count, and distinct count. The Parquet codec reports the minimum, maximum, and null count of every orderable column.

### Changed

- **Nil metadata as empty metadata**: `Write`, `StreamWrite`, `StreamWriteRecords`, and `Volume.Commit` treat nil metadata as empty instead of returning an error.

### Upgrade Notes

- **Nil metadata**: code that expected an error for nil metadata no longer receives one.
- **Statistics are optional**: manifests without statistics remain valid.

---

## [0.6.0] - 2026-02-07

### Breaking Changes

- **New names for the dataset types**: the new names distinguish them from the Volume types, and this release provides no aliases.

  | Before | After |
  |---|---|
  | `SnapshotID`, `Snapshot` | `DatasetSnapshotID`, `DatasetSnapshot` |
  | `Reader`, `NewReader` | `DatasetReader`, `NewDatasetReader` |
  | `SegmentRef`, `SegmentListOptions`, `ListSegments` | `ManifestRef`, `ManifestListOptions`, `ListManifests` |
  | `ErrOptionNotValidForReader` | `ErrOptionNotValidForDatasetReader` |

### Added

- **Volume**: a Volume persists sparse byte ranges of one object of fixed length. `NewVolume` creates one. `StageWriteAt` writes a block, `Commit` publishes staged blocks as a snapshot, and `ReadAt`, `Latest`, `Snapshots`, and `Snapshot` read them. `ReadAt` returns the new `ErrRangeMissing` for a range that committed blocks do not fully cover, and `Commit` returns `ErrOverlappingBlocks` for blocks that overlap. `CONTRACT_VOLUME.md` specifies the model, and `examples/volume_sparse/` demonstrates it.

### Upgrade Notes

- **Renames**: replace each name according to the table. Behavior is unchanged.

---

## [0.5.0] - 2026-02-06

### Added

- **Parquet codec**: `NewParquetCodec(schema, opts...)` encodes records as Parquet according to a `ParquetSchema` of `ParquetField` values, and returns an error for an invalid schema. `WithParquetCompression` selects Snappy (the default), Gzip, or no compression within the file. For a record that lacks a required field or holds a value of the wrong type, the codec returns the new `ErrSchemaViolation`, and for a malformed file it returns `ErrInvalidFormat`. The codec ignores fields that the schema does not name. `examples/parquet/` demonstrates the codec.

### Upgrade Notes

- **Parquet does not stream**: `StreamWriteRecords` returns `ErrCodecNotStreamable` with the Parquet codec, because a Parquet file ends with a footer that references every row group. `Write` encodes Parquet.
- **Compression**: with the Parquet codec, configure `NewNoOpCompressor()`, because Parquet compresses within the file.

---

## [0.4.1] - 2026-02-05

### Fixed

- **Large S3 uploads are atomic**: an upload larger than 5 GB completes with `If-None-Match`. On a backend that honors it, the upload can no longer replace an object that a concurrent writer created after the existence check.

### Known Limitations

- **Other S3-compatible backends**: Lode verifies the conditional completion on AWS S3 only. A backend that does not honor `If-None-Match` on `CompleteMultipartUpload` may reject large uploads or lose their atomicity. The `lode/s3` package documentation lists backend support.

---

## [0.4.0] - 2026-02-05

### Breaking Changes

- **`StreamWriteRecords` takes the records before the metadata**: the signature is `StreamWriteRecords(ctx, records, metadata)`.

### Added

- **Zstandard compression**: `NewZstdCompressor()`.

### Known Limitations

- **Cleanup after cancellation**: when a caller cancels the context of a stream write, Lode attempts to remove the partial object but does not guarantee its removal.

### Upgrade Notes

- **Argument order**: exchange the last two arguments of every `StreamWriteRecords` call.

---

## [0.3.0] - 2026-02-04

### Breaking Changes

- **`Dataset` and `s3.API` gain methods**: `Dataset` adds `StreamWrite` and `StreamWriteRecords`, and `s3.API` adds `CreateMultipartUpload`, `UploadPart`, `CompleteMultipartUpload`, and `AbortMultipartUpload`, so a type that implements either interface must add them.

### Added

- **Streaming writes**: `Dataset.StreamWrite(ctx, metadata)` returns a `StreamWriter` that streams one blob into storage, and `Dataset.StreamWriteRecords(ctx, metadata, records)` encodes the records of a `RecordIterator` as they arrive, so the Dataset holds neither payload whole in memory. The memory store still maintains each object in memory. Streaming records requires a codec that implements `StreamingRecordCodec` and a layout without partitioning. The new sentinels `ErrCodecConfigured`, `ErrCodecNotStreamable`, `ErrNilIterator`, and `ErrPartitioningNotSupported` report misuse. ([#48](https://github.com/pithecene/lode/pull/48), [#49](https://github.com/pithecene/lode/pull/49), [#50](https://github.com/pithecene/lode/pull/50))
- **Checksums**: `WithChecksum(NewMD5Checksum())` records a checksum of each data file in the manifest. The `Checksum` and `HashWriter` interfaces support other algorithms.
- **Documentation**: the README gains a quick start and guidance on choosing among `Write`, `StreamWrite`, and `StreamWriteRecords`, and `PUBLIC_API.md` lists every sentinel error and the options that each constructor accepts.

### Changed

- **S3 uploads use constant memory**: `Put` spools the payload to a temporary file instead of reading it into memory, and an upload larger than 5 GB uses a multipart upload. ([#50](https://github.com/pithecene/lode/pull/50), [#51](https://github.com/pithecene/lode/pull/51))

### Known Limitations

- **Large S3 uploads**: an upload larger than 5 GB checks for an existing object before it begins, so a concurrent writer can create the object in the interval (resolved in 0.4.1).
- **Cleanup after cancellation**: when a caller cancels the context of a stream write, Lode attempts to remove the partial object but does not guarantee its removal.

### Upgrade Notes

- **Calls**: the new APIs are additions, and existing calls are unchanged.
- **Implementations of the interfaces**: a type that implements `Dataset` adds `StreamWrite` and `StreamWriteRecords`, and a type that implements `s3.API` adds the four multipart methods.

---

## [0.2.0] - 2026-02-03

### Added

- **S3 adapter**: the package `lode/s3` stores datasets in AWS S3 and S3-compatible stores, with examples for AWS S3, MinIO, LocalStack, and Cloudflare R2.

### Changed

- **License**: the Apache License 2.0 governs Lode.

### Known Limitations

- **One writer per dataset**: Lode does not coordinate concurrent writers.
- **In-memory uploads**: the S3 adapter reads each payload into memory, so an upload cannot exceed 5 GB, the limit of one `PutObject`.
- **Best-effort cleanup**: Lode attempts to remove partial objects but does not guarantee their removal.

### Upgrade Notes

- **Import path**: code that used the experimental adapter under `internal/` imports `lode/s3`.

---

## [0.1.0] - 2026-02-03

### Added

- **Datasets**: datasets and readers with immutable snapshots, manifests, and explicit metadata.
- **Layouts**: the default, Hive, and flat layouts, with dataset enumeration and partition pruning.
- **Stores**: a filesystem store (`NewFSFactory`) and an in-memory store (`NewMemoryFactory`), with range reads through `ReadRange` and `ReaderAt`.
- **Codecs and compression**: a JSON Lines codec, a Gzip compressor, and a no-op compressor, which is the default.
- **Examples**: the default layout, the Hive layout, manifest-driven discovery, and blob upload.

### Known Limitations

- **One writer per dataset**: concurrent writers to one dataset can corrupt its history.
- **Cleanup of partial objects**: objects from failed writes may remain.
- **Discovery through manifests only**: Lode does not find data files that no manifest lists.

### Upgrade Notes

- **Requirements**: Go 1.25.6 or later. The filesystem root and an S3 bucket must exist before use. Lode creates directories beneath the root but neither the root nor the bucket.

---

<!-- jscpd:ignore-start -->

[Unreleased]: https://github.com/pithecene/lode/compare/v0.20.2...HEAD
[0.20.2]: https://github.com/pithecene/lode/compare/v0.20.1...v0.20.2
[0.20.1]: https://github.com/pithecene/lode/compare/v0.20.0...v0.20.1
[0.20.0]: https://github.com/pithecene/lode/compare/v0.19.0...v0.20.0
[0.19.0]: https://github.com/pithecene/lode/compare/v0.18.7...v0.19.0
[0.18.7]: https://github.com/pithecene/lode/compare/v0.18.6...v0.18.7
[0.18.6]: https://github.com/pithecene/lode/compare/v0.18.5...v0.18.6
[0.18.5]: https://github.com/pithecene/lode/compare/v0.18.4...v0.18.5
[0.18.4]: https://github.com/pithecene/lode/compare/v0.18.3...v0.18.4
[0.18.3]: https://github.com/pithecene/lode/compare/v0.18.2...v0.18.3
[0.18.2]: https://github.com/pithecene/lode/compare/v0.18.1...v0.18.2
[0.18.1]: https://github.com/pithecene/lode/compare/v0.18.0...v0.18.1
[0.18.0]: https://github.com/pithecene/lode/compare/v0.17.1...v0.18.0
[0.17.1]: https://github.com/pithecene/lode/compare/v0.17.0...v0.17.1
[0.17.0]: https://github.com/pithecene/lode/compare/v0.16.0...v0.17.0
[0.16.0]: https://github.com/pithecene/lode/compare/v0.15.0...v0.16.0
[0.15.0]: https://github.com/pithecene/lode/compare/v0.14.0...v0.15.0
[0.14.0]: https://github.com/pithecene/lode/compare/v0.13.0...v0.14.0
[0.13.0]: https://github.com/pithecene/lode/compare/v0.12.2...v0.13.0
[0.12.2]: https://github.com/pithecene/lode/compare/v0.12.1...v0.12.2
[0.12.1]: https://github.com/pithecene/lode/compare/v0.12.0...v0.12.1
[0.12.0]: https://github.com/pithecene/lode/compare/v0.11.0...v0.12.0
[0.11.0]: https://github.com/pithecene/lode/compare/v0.10.0...v0.11.0
[0.10.0]: https://github.com/pithecene/lode/compare/v0.9.1...v0.10.0
[0.9.1]: https://github.com/pithecene/lode/compare/v0.9.0...v0.9.1
[0.9.0]: https://github.com/pithecene/lode/compare/v0.8.0...v0.9.0
[0.8.0]: https://github.com/pithecene/lode/compare/v0.7.4...v0.8.0
[0.7.4]: https://github.com/pithecene/lode/compare/v0.7.3...v0.7.4
[0.7.3]: https://github.com/pithecene/lode/compare/v0.7.2...v0.7.3
[0.7.2]: https://github.com/pithecene/lode/compare/v0.7.1...v0.7.2
[0.7.1]: https://github.com/pithecene/lode/compare/v0.7.0...v0.7.1
[0.7.0]: https://github.com/pithecene/lode/compare/v0.6.0...v0.7.0
[0.6.0]: https://github.com/pithecene/lode/compare/v0.5.0...v0.6.0
[0.5.0]: https://github.com/pithecene/lode/compare/v0.4.1...v0.5.0
[0.4.1]: https://github.com/pithecene/lode/compare/v0.4.0...v0.4.1
[0.4.0]: https://github.com/pithecene/lode/compare/v0.3.0...v0.4.0
[0.3.0]: https://github.com/pithecene/lode/compare/v0.2.0...v0.3.0
[0.2.0]: https://github.com/pithecene/lode/compare/v0.1.0...v0.2.0
[0.1.0]: https://github.com/pithecene/lode/releases/tag/v0.1.0
