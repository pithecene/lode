# Lode Complexity Bounds Contract

---

## Bounded Cost of Public Methods

Every public method MUST have a documented, bounded cost. Exceeding a
documented bound is a defect. Hot-path operations MUST NOT scale with the
depth of a dataset's or volume's snapshot history.

---

## Definitions

### Cost Dimensions
- **Store calls**: backend round trips (`Get`, `Put`, `List`, `ListPrefixes`,
  `Exists`, `Delete`, `ReadRange`, `CompareAndSwap`)
- **Memory**: peak heap allocation relative to payload, manifest, or listing
  size
- **CPU**: algorithmic complexity class

### Variables

| Variable | Meaning |
|----------|---------|
| `S` | Committed snapshots in a dataset or volume |
| `D` | Candidate dataset child prefixes under `datasets/` |
| `C` | Canonical-only Hive snapshots lacking partition manifests |
| `B` | Cumulative committed blocks in a volume snapshot |
| `K` | New blocks in a volume commit (or selected snapshots in `Expire`) |
| `F` | Data objects in a dataset snapshot |
| `R` | Records in a write or read (or covering blocks in `ReadAt`) |
| `P` | Touched partitions in a dataset write |
| `M` | Manifests yielded by `Manifests` |
| `N` | Keys returned by `Store.List` |
| `L` | Byte length of a requested range |

### Path Classification
- **Hot path**: steady-state reads and writes (`Write`, `StreamWrite`,
  `Latest`, `Snapshot`, `Read`, `OpenObject`, `ReaderAt`, `StageWriteAt`,
  `Commit`, `ReadAt`). Costs of `O(S)`, `O(B)` linear scans on lookup, or
  unbounded `List` calls are defects.
- **Cold path**: explicit enumerations and lifecycle maintenance
  (`ListDatasets`, `ListPartitions`, `Manifests`, `Snapshots`, `Expire`,
  `Sweep`, `RemoveDataset`, `volume.Remove`).
- **Degraded path**: backward-compatibility or crash-recovery fallback when
  `latest` or a canonical manifest is absent.

---

## Store Interface

| Method | Calls | Memory | Notes |
|--------|-------|--------|-------|
| `Put` | 1 (atomic) or `2 + ⌈size/partSize⌉` (multipart) | O(1) spooled (`FS`, `s3.Store`) or O(payload) (`Memory`) | Atomic no-overwrite |
| `Get` | 1 | O(1) stream | Returns `io.ReadCloser` |
| `Exists` | 1 | O(1) | |
| `Delete` | 1 | O(1) | Idempotent |
| `CompareAndSwap` | 1–2 | O(pointer) | 1 conditional `PutObject` on S3 when `ETag` is cached or `expected == ""` |
| `ReadRange` | 1 | O(min(L, available)) | |
| `ReaderAt` | 1 to open + 1 per `ReadAt` | O(L) per read | |
| `List` | `⌈N/page⌉` | O(N) | Materializes all keys matching prefix |
| `ListPrefixes` | `⌈D/page⌉` | O(D) | S3 delimiter listing (`PrefixLister`) |

For `SingleProcess`, the following bounds count calls to the wrapped store:

- `Delete` makes at most three calls. If the target exists, one `Exists`
  call precedes deletion of the journal and target. Otherwise, at most two
  `Exists` calls precede one `Delete` call.
- `ReaderAt` opens the target, then opens the journal if the target is missing.
  Each read from a journal-backed reader makes at most two `ReaderAt` calls
  and one `ReadAt` call, including after the target is recreated. A reader
  opened on the target makes one `ReadAt` call and incurs the same additional
  calls only if that read returns `ErrNotFound`.
- Each read that reopens an object also incurs the wrapped store's memory
  cost of opening it. For `Memory`, each successful open copies the whole
  object.

---

S3 returns child prefixes in pages without transferring every descendant
key. Memory examines its key map. FS can descend into a child directory
to find an object. Dataset listing applies its limit after discovery, so a
page of one dataset can still inspect other candidates.

## Opening a Dataset Handle or View

| Operation | Store Calls |
|-----------|-------------|
| `Root.Records`, `Root.Blobs` (warm: pointer names committed manifest) | 1 `Get` (pointer) + 1 `Get` (manifest) |
| `Root.Records`, `Root.Blobs` (empty dataset) | 1 `Get` (pointer) + scan fallback + 1 `List` (foreign-layout check) + at most 1 `ReadRange` (4 KiB; a `Get` read to 4 KiB without `RangeReader`) per other `manifest.json` |
| `ReadRoot.Records`, `ReadRoot.Blobs` (warm, without `WithLayout`) | 1 `Get` (pointer) + at most 2 `Get` calls (probing `snapshots/` then `segments/`) |
| `ReadRoot.Records`, `ReadRoot.Blobs` with `WithLayout(l)` | 1 `Get` (pointer) + 1 `Get` (manifest in `l`'s directory; +1 `Exists` on miss) |
| `ReadRoot.Records`, `ReadRoot.Blobs` with `WithAnchor(id)` | At most 2 `Get` calls for `id`'s canonical manifest (1 `Get` when combined with `WithLayout`), 1 pointer `Get` to check the removal fence, and retains a private manifest copy |

A view that finds no head, or no snapshot of its `WithAnchor` ID, makes the same
foreign-layout check, and so does each attempt of a first commit.

Opening a handle or view writes nothing to storage.

---

## Dataset Write Operations

| Operation | Store Calls (warm) | Store Calls (cold) | Memory |
|-----------|-------------------|--------------------|--------|
| `Records.Write` (unpartitioned) | 6–7 fixed (`Put` data + `Put` staged + `Exists` abort fence + CAS + `Put` manifest + `Get` pointer + `Delete` staged) | scan fallback | O(R + encoded) |
| `Records.Write` (`P` partitions) | `2P + 6` to `2P + 8` (`P` data `Put` + `P` reference `Put` + `Put` staged + `Exists` abort fence + CAS + 1 canonical manifest `Put` + `Get` pointer + `Delete` staged; +1 `index-complete.json` `Put` on initial commit) | scan fallback | O(R + encoded) |
| `Blobs.Write` | 6–7 fixed | scan fallback | O(payload) |
| `Blobs.StreamWrite` | 6–7 fixed | scan fallback | O(1) streaming |
| `Records.StreamWrite` | 6–7 fixed | scan fallback | O(1) streaming |

Staging and pending-head notes:
- Every dataset commit stages an immutable attempt copy under `staged/<id>/<attempt>.json`
  before `CompareAndSwap` and deletes its staged attempt copy (or copies, in
  descending order after CAS retries) once the canonical manifest is published.
- When `latest` names a pending commit whose canonical manifest is not yet
  persisted, `Latest`, view opens, and writers inspect the staged attempt keys
  via sequential `Get` probes without calling `Store.List`.
- Hot-path commits after open MUST NOT call `Store.List`.

After a failed Dataset or Volume pointer CAS, reconciliation reads the pointer.
For a different head, it reads at most two manifest paths per ancestor it
examines and retains one visited ID per ancestor. For an ancestor
without a manifest, a dataset first reads its tombstone (1 `Get`, plus 1
`Exists` when it has one). The walk then repeats that ancestor's read with a
backoff from 10 ms to 250 ms. One two-second context deadline covers the waits
and repeated reads of an attempt: a store that ignores its context can finish
a read after it. An ancestor that stays missing costs one more pointer `Get`.
A successful CAS adds no ancestry reads.

---

## Dataset Read Operations

| Operation | Path | Store Calls | Memory | CPU |
|-----------|------|-------------|--------|-----|
| `Latest` (warm) | Hot | 2 `Get` calls (pointer + manifest) | O(manifest) | O(1) |
| `Latest` (degraded scan) | Degraded | 1 `List` + 1 `Get` + tombstone checks per scanned candidate | O(N) | O(N) |
| `Snapshot(id)` | Hot | 2 `Get` calls (1 pointer `Get` and 1 `Exists` for a live canonical anchor; +1 tombstone `Get` on miss when `IndexComplete`, with `0` `List` calls) | O(manifest) | O(1) |
| `Snapshot(id)` fallback (unmigrated Hive miss) | Degraded | 2 `Get` calls + 1 tombstone `Get` + 1 `List` + 1 `Get` | O(N) | O(N) |
| `Read(id)` | Hot | snapshot lookup + `F` object reads | O(R_total) | O(R_total) |
| `Snapshots()` | Cold | 1 `List` (`segments/` or `snapshots/` only when canonical-all) + `1 + S` `Get` calls | O(S × manifest) | O(S log S) |
| `OpenObject` | Hot | 1 `Get` | O(1) stream | O(1) |
| `ReaderAt` | Hot | 1 to open + 1 per `ReadAt` (see [Store Interface](#store-interface) for `SingleProcess`) | O(L) per read plus any reopen cost | O(1) excluding storage calls |

---

## Enumeration and Removal

| Operation | Path | Store Calls | Memory |
|-----------|------|-------------|--------|
| `ListDatasets` (with `PrefixLister`) | Cold | 1 `ListPrefixes` + `D` pointer `Get` calls + at most `2D` `Exists` calls (per-dataset `List` only when pointerless or pending) | O(D) |
| `ListDatasets` (without `PrefixLister`) | Cold | 1 `List` + `D` pointer `Get` calls | O(N) |
| `ListPartitions` (Hive, fully indexed) | Cold | 1 `List` + 1 pointer `Get` (+`Exists` per candidate on `Prefix` `1.3.0` references; +1 `expired/` `List` only when unreferenced legacy partition `manifest.json` keys appear) | O(N) |
| `ListPartitions` (Hive, `C` canonical-only) | Cold | 1 `List` + `1 + C` `Get` calls (+1 `expired/` `List` only when unreferenced legacy partition `manifest.json` keys appear) | O(N + manifest) |
| `Manifests` (`M` yielded, `S` skipped, `E` = 1 when a failed load ends it, `P` = `Prefetch`) | Cold | 1 `List` + `1 + M + S + E` `Get` calls (`0` `expired/` `List` calls on `1.3.0` partition `reference` keys; +1 `expired/` `List` only when unreferenced legacy partition `manifest.json` keys appear), plus up to `P` loads past the last manifest a caller takes | O(N + manifest), or O(N + P × manifest) with `P` set |
| `Root.RemoveDataset` | Cold | 1 `Get` + 1 `CompareAndSwap` + at most 2 `Exists` + 1 `List` + `N` `Delete` calls | O(N) |

- `ListPartitions` derives partition paths directly from listed
  partition-manifest keys, reading manifests only for unindexed canonical-only
  snapshots (`C = 0` in steady state).
- `Manifests` loads and validates only the `M` manifests yielded within the
  `(StartAfter, Limit)` window, plus each skipped manifest, the one failed
  load that ends the listing when a load fails, and at most `Prefetch` loads
  past the last manifest a caller takes when it stops early or a load fails. With `Prefetch` set, up to that many `Get` calls run at
  once, and up to that many loaded manifests wait for the caller.
- When tombstones exist, `Snapshots`, `ListPartitions`, and `Manifests` check
  tombstone validity and canonical manifest presence only for tombstoned
  snapshot IDs lacking a loaded canonical manifest.

---

## Dataset Retention

| Operation | Path | Store Calls | Memory |
|-----------|------|-------------|--------|
| `Expire` (`IDs` only, canonical-all dataset, `K` selected) | Cold | `(K + 1)` pointer checks + `O(K)` direct manifest/tombstone/object operations (`0` `List` calls) | O(K × manifest) |
| `Expire` (`Partition` / `Before` or unmigrated Hive, `K` selected) | Cold | 1 `List` + `(K + 1)` pointer checks + `O(K)` manifest/tombstone reads and writes + object/manifest `Delete` calls | O(N + K × manifest) |
| `Expire` with `DryRun` (`K` selected) | Cold | 1 `List` + 1 pointer check + `O(K)` manifest/tombstone reads | O(N + K × manifest) |
| `Sweep` (`T` tombstones, `D_del` deleted) | Cold | 2 `List` + 1 pointer `Get` + `T` tombstone `Get` + settling/orphan/reindex checks + `D_del` `Delete` calls | O(N + Σ tombstone inventories + 1 snapshot's manifests) |
| `Snapshot(id)` / `Read(id)` on expired ID | Hot miss | +1 `Get` (tombstone) | O(1) |

---

## Volume Operations

| Operation | Path | Store Calls | Memory | CPU |
|-----------|------|-------------|--------|-----|
| `StageWriteAt` | Hot | 1 `Put` | O(block) | O(block) |
| `Commit` (warm) | Hot | 6 fixed (`Get` parent + `Put` staged + CAS + `Put` canonical + `Get` pointer + `Delete` staged) | O(B) | O(B + K log K) |
| `Commit` (cold) | Degraded | +1 `List` | +O(N) | +O(N) |
| `ReadAt` | Hot | 1 `Get` + `R` `ReadRange` | O(L) | O(log B + R) |
| `ReaderAt` | Hot | 1 `Get` | O(B) | O(B) |
| `SnapshotReaderAt.ReadAt` | Hot | `R` `ReadRange` | O(L) | O(log B + R) |
| `Latest` (warm) | Hot | 2 `Get` calls | O(B) | O(1) |
| `Snapshot(id)` | Hot | 1 `Get` | O(B) | O(B) |
| `Snapshots()` | Cold | 1 `List` + `1 + S` `Get` calls | O(S × B_avg) | O(S × B_avg + S log S) |
| `Head` | Hot | 1 `Get` (+1 `List` only when pointer absent) | O(1) | O(1) |
| `Remove` | Cold | 1 `Get` + 1 `CompareAndSwap` + at most 1 `Exists` + 1 `List` + `N` `Delete` calls | O(N) | O(N) |

`ReadAt` and `SnapshotReaderAt.ReadAt` make one additional `Get` to check the
removal fence if a block read returns `lode.ErrNotFound`.

---

## Design Invariant

> **Every public method has a documented cost.
> A cost that exceeds the documented bound is a defect, not a trade-off.**
