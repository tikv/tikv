# `components/raftstore` Maintenance Guide

## Purpose And Scope

`raftstore` owns the classic raft-kv region replica state machines and most
region-level distributed systems behavior on that engine path:

- routing raft and admin requests
- peer/store FSM execution
- local read decisions
- snapshot generation and application
- split/merge and metadata transitions
- PD heartbeat and region/store statistics
- raft log storage and peer storage state

This crate is one of the highest-risk maintenance surfaces in TiKV.

## Architectural Views

### Responsibility view

- region replica state machines
- peer/store/apply coordination
- local-read and read-index policy
- snapshot generation/application
- split/merge and region metadata transitions
- PD-facing region/store reporting

### Runtime view

- outer layers route requests here through router and transport traits
- batch/FSM execution drives peer and store polling
- worker subsystems offload PD, snapshot, split-check, read, and cleanup tasks

## Process Lifecycle And Startup Sequencing

- Startup ownership comes from `components/server` and `src/server/raft_server`.
- During startup, routers, batch systems, workers, transport, coprocessor host,
  and metadata delegates are wired before the node begins serving traffic.
- During shutdown, pollers and workers must drain in an order that preserves
  callback completion and avoids orphaning peer/store state.

Concrete startup anchors:

- batch-system creation:
  `store/fsm/mod.rs`
- store bootstrap and runtime start:
  `src/server/raft_server.rs`
- server-side routing bridge:
  `router.rs`, `src/server/raftkv/mod.rs`

## Data Model And Metadata Contracts

- Region metadata:
  id, epoch, peers, bounds, merge/split state
- Raft metadata:
  term, index, hard/soft state, truncated state, apply state
- Snapshot metadata:
  key, apply state, state transitions, snapshot file set
- Read metadata:
  lease/read progress, read-index contexts, local reader delegates

With `rocksdb.defaultcf.titan.enable-blob-raw-size` enabled, TiKV
uses the original blob value length when building `tikv.range_index`. The
range index, BlobIndex and WAL encodings stay unchanged.

Titan stores known lengths in the optional `TitanDB.blob_raw_sizes` SST
meta block. V1 starts with a version byte and a compression byte. Each entry
uses 20 bytes before compression (8-byte file number, 8-byte offset, 4-byte
raw length). Titan uses Zstd only when it saves space. The table reader
keeps the block handle. Reading table properties during GC initialization
or Region size estimation does not load the list of lengths.

Each input iterator loads the block on its first lookup for a BlobIndex
retained by compaction. Titan searches the sorted entries by blob address.
Flush records lengths for new blobs and looks up GC replacements in the
per-CF cache. Ordinary compaction carries known lengths forward. These
paths work even when backfill is disabled.

The online switch `enable-blob-raw-size-backfill` defaults to true and
takes effect only when `enable-blob-raw-size` is enabled. Manual repair
checks it before each missing length. Use `tikv-ctl compact -r <region-id>
--bottommost=force` to request a bottommost same-level rewrite above L0.
The rewrite can span adjacent Regions, but only missing lengths inside the
requested range can trigger blob reads. Recovery uses the startup setting
for GC writes during WAL replay and the startup flush. The engine's read
limiter still applies.

When a length remains unknown, Titan keeps the BlobIndex and omits its
length. TiKV counts the encoded blob length plus key and index bytes.
A later manual repair can retry and update the estimate.
Before downgrading, check the target build. Older RocksDB builds with
assertions enabled can abort when verifying an SST with this block.

`tikv_engine_titan_blob_raw_size_entries_total{state="known|unknown"}` counts
valid BlobIndex entries observed while building range properties. Counts are
reported at collector finish; repeated compactions count entries again, and a
later build/install failure does not roll them back. This measures construction
activity, not the current live-data inventory. `unknown` includes the legacy
callback without a raw-size hint. Counts accumulate locally, with no per-entry
global metric update. Existing `tikv_engine_blob_gc_flow_bytes` series expose
GC keys relocated, encoded blob bytes relocated/read, and raw record bytes
written (key plus value); these are distinct byte measures.

`tikv_engine_titan_blob_raw_size_backfill_reads_total{db="kv"}` counts logical
blob-read attempts in `ResolveRawSize` during recovery and compaction.
Its subset
`tikv_engine_titan_blob_raw_size_backfill_read_failures_total{db="kv"}` counts
all failed attempts, including NotFound, I/O and corruption errors. Known
meta block entries and GC size-cache hits do not increment either counter;
ordinary value reads, level merge and GC relocation reads are also excluded.
These use Titan tickers exported by the existing engine-statistics reporter,
so they include attempts even if the output build later fails. The exported
Prometheus counters accumulate across reporting intervals and reset on process
restart; `rate()` gives attempt frequency and failures/attempts gives the failure
ratio over the same interval. Auxiliary read failures still preserve the index.

High-risk contracts:

- `RaftCmdRequest` header validation against region epoch and peer identity
- classic load-based split candidates may outlive the peer identity observed
  with their read statistics; execution must re-enter the current peer FSM and
  build the split request from its current Region and peer; a local follower
  rejects the candidate rather than forwarding it to the current leader
- persisted apply/raft state alignment in `peer_storage.rs`
- Split-created regions can have persisted `RegionLocalState` and
  `RaftApplyState` before their initial `RaftLocalState` is persisted.
  `init_raft_state` supplies the fixed initial state in memory during startup.
  The snapshot recovery metadata collector in
  `components/snap_recovery/src/region_meta_collector.rs` reuses this fallback
  for missing Raft state and preserves lazy persistence.
- callback/result semantics in `store/msg.rs` and `store/fsm/apply.rs`

## Start Here

- `components/raftstore/src/lib.rs`
- `components/raftstore/src/router.rs`
- `components/raftstore/src/store/mod.rs`
- `components/raftstore/src/store/fsm/mod.rs`
- `components/raftstore/src/store/fsm/apply.rs`
- `components/raftstore/src/store/peer.rs`
- `components/raftstore/src/store/peer_storage.rs`
- `components/raftstore/src/store/msg.rs`
- `components/raftstore/src/store/worker/mod.rs`

## Must-Read File Order

1. `components/raftstore/src/router.rs`
2. `components/raftstore/src/store/msg.rs`
3. `components/raftstore/src/store/fsm/store.rs`
4. `components/raftstore/src/store/fsm/apply.rs`
5. `components/raftstore/src/store/peer.rs`
6. `components/raftstore/src/store/peer_storage.rs`
7. `components/raftstore/src/store/worker/read.rs`
8. `components/raftstore/src/store/worker/pd.rs`

## Internal Structure

### Routing and outer interfaces

- `router.rs` defines the router traits and the server-facing router wrapper.
- `store/msg.rs` is the central message taxonomy:
  `PeerMsg`, `StoreMsg`, `SignificantMsg`, callbacks, ticks, and request
  wrappers.
- `store/transport.rs` defines the internal transport traits.

### Core FSM execution

- `store/fsm/peer.rs` and `store/fsm/store.rs` own the poll-loop behavior for
  peer FSMs and the store FSM.
- `store/fsm/apply.rs` owns committed-log apply, callback completion, and
  apply-state persistence.
- `store/peer.rs` is the core replica state machine and policy engine.
- `store/hibernate_state.rs` manages hibernation and wake-up behavior.

### Persistent region/raft state

- `store/peer_storage.rs` owns apply/raft state persistence and snapshot state.
- `store/entry_storage.rs` owns raft log entry storage, cache-assisted fetches,
  and term lookup fallback to the Raft log engine.
- `store/region_meta.rs` models persisted region and raft metadata.

### Reads, snapshots, and async IO

- `store/read_queue.rs` owns read-index queueing and batching.
- `store/region_snapshot.rs` is the region-scoped snapshot view.
- `store/snap/*` owns snapshot files and application helpers.
- `store/async_io/*` separates read/write background IO from FSM execution.
- The async writer observes `store/config.rs::Config` through `VersionTrack`.
  After a database write it refreshes the configured write-wait duration and
  hint, while preserving the adaptive wait learned by the recorder.

### Worker sub-systems

- `store/worker/pd.rs`: store and region stats, PD heartbeats
- `store/worker/split_check.rs`: split detection and buckets
- `store/worker/snap_gen.rs`: snapshot generation
- `store/worker/read.rs`: local reader and read delegates
- `store/worker/refresh_config.rs`: runtime config propagation

### Coprocessor hooks

- `coprocessor/dispatcher.rs` hosts raftstore observers.
- `coprocessor/region_info_accessor.rs` exposes region metadata for other
  subsystems.
- `coprocessor/split_observer.rs` emits a best-effort notification when all
  proposed split keys collapse to invalid Region boundaries. The notification
  must remain non-blocking and must not enqueue per-failure compaction work on
  raftstore cleanup workers; the server-side auto-compaction runner coalesces
  it into a bounded scan wake-up.

## Critical Invariants

- Peer destruction can wait for persisted readies and flushed log GC before
  scheduling metadata cleanup. Once scheduled, cleanup and destruction observers
  must not run again, and late merge messages must preserve `ReadyToDestroy`
  while waiting for the region worker's completion message.
  Completion identifies the original FSM instance as well as its peer ID,
  because split may replace an uninitialized FSM with the same peer ID. Under
  the `StoreMeta` lock, finalization must leave a split replacement's mailbox
  and shared metadata intact even if the old FSM already received completion.
  A late target snapshot must wait for the source's existing cleanup. Cleanup
  completion reconciles its dependency under the `StoreMeta` lock even if it
  precedes the snapshot's Step1 notification. An independently destroyed source
  can release a `need_atomic` dependency only while its readiness flag is false;
  a ready source must finish through the atomic snapshot protocol.
- Before snapshot cleanup, `store/worker/region.rs` must invalidate overlapping
  transactional and API V2 RawKV GC reads and exclude new ones until apply
  exits, including on error. Track physical ranges across Region merges and
  cover both SST ingestion and
  WriteBatch apply. Keep GC write guards separate from the compaction filter's
  ingest latch so a stalled GC write can wait for compaction.
- Region epoch checks must remain strict. Most stale command and split/merge
  safety depends on this.
- Normal load-based split keys must be validated against the current Region's
  exclusive range before requesting split IDs from PD.
- A no-valid-split-key notification is only a scheduling hint. It must not
  bypass GC-safe-point checks, candidate admission, execution-time rechecks, or
  auto-compaction I/O bounds.
- A `Peer` must preserve role, applied index, raft log, and lease/read-progress
  consistency across ticks and messages.
- `EntryStorage` caches are performance hints, not an authority for unknown
  Raft-log state. `TermCache` may answer a lookup only within its explicitly
  known index interval; in particular, its final cached term must not be
  inferred to cover later indices. A miss must fall back to the Raft log
  engine.
- Snapshot lifecycle must not leak:
  generation, transport, application, and cleanup are all coupled.
- Local reads must only bypass raft when lease and read-progress guarantees are
  valid.
- Resolved-ts `RegionReadProgress` has split ownership: region metadata paths
  may refresh epoch/peers, but leader ID and term must be published by Raft
  Ready leader/term transitions.
- FSM messages must preserve ordering assumptions between peer/store/apply
  workers.
- The PD worker and split-check workers must be constructed from clones of the
  same `CoprocessorHost`, so they share one `SplitValidator`. If they use
  separate validators, PD's automatic-split disable notifications do not reach
  the split-check worker and the early scan guard silently stops working.
- Disabled automatic splits must still refresh approximate statistics and keep
  idle checks eligible for size/key or table-boundary splits, so re-enabling or
  validator expiry can resume splitting without additional writes. Small size
  and key estimates alone cannot rule out a table-boundary split. Once normal
  checks resume, an automatic whole-Region check with no applicable checkers,
  or no approximate split keys and both estimates below their split thresholds,
  must clear both retry hints so idle in-table Regions stop checking even with
  bucket-only checkers. An empty approximate result alone cannot rule out a
  split: size/key estimates include memtables, but split candidates require SST
  properties. For empty approximate results, retain retry hints if either
  estimate is missing or at or above its threshold, so a later flush can resume
  splitting without new writes. A partial key-range check cannot establish that
  the entire Region is unsplittable. During disabled refreshes, low estimates
  must not clear split hints established by earlier full scans.
- Approximate checks selected for buckets must still honor table-boundary
  splits. The table checker returns an already known boundary or requests a
  scan fallback when the boundary requires examining keys; disabled automatic
  splits must return before either checker construction or that fallback.
- Store-to-peer broadcasts can fan out one peer message per region. Keep this
  work bounded on the store FSM. `StoreUnreachable` must only do its per-store
  backoff check, snapshot the target region IDs, and enqueue the first
  `StoreUnreachableBatch`.
- `StoreUnreachableBatch`, `StoreResolvedBatch`, and
  `UpdateReplicationModeBatch` process one bounded slice of a fixed region-ID
  snapshot and self-enqueue the next offset when more regions remain. The
  self-enqueued batch must stay out of the current `handle_msgs` drain; it is
  handled by the next control-message drain. That next drain may still run
  immediately inside the same `Poller::poll()`, because batch-system can release
  and re-take the control FSM without waiting for another poller scheduling
  cycle.
- Pending pre-transfer-leader messages and cache warm-up state belong to the
  leader ID and term that accepted them. They must be discarded when either
  changes, including term changes that do not yield a new Raft `SoftState`.
- Any write-path change must preserve callback completion and region-error
  semantics.

## Observability And Operational Signals

- metrics under `store/metrics.rs`, `store/local_metrics.rs`, and worker metrics
- `split_success` and `split_failed` cover load-split attempts after they reach
  PD split-ID allocation or admin-request handling; candidates rejected earlier
  by routing, leadership, epoch/key validation, or scheduler delivery are
  logged where applicable and are not included; CPU half-split candidates use
  the split-check outcome metrics
- PD heartbeat and region/store statistics
- `store/worker/pd.rs` merges `ReadStats` from both read pools and the
  transaction scheduler, so region heartbeat read-byte deltas include storage
  reads caused by foreground write commands.
- logs around snapshot, split/merge, peer lifecycle, disk-full, and unsafe
  recovery paths
- memory accounting for raft entries/messages/apply state
- `tikv_config_raftstore` reports ordinary duration fields in seconds.
  `raft_write_wait_duration` is the historical microsecond exception.
- Startup and online updates share the
  `consistency_check_interval_seconds` label; online updates must not create a
  separate `consistency_check_interval` series.
- Resolved-ts CheckLeader anomalies should expose both sides of the decision:
  leader-side local skip/request/response state and follower-side registry miss
  or cached leader tuple mismatch details.

Open these first when triaging:

- `store/metrics.rs`
- `store/local_metrics.rs`
- `store/worker/pd.rs`
- `store/worker/read.rs`

## Change Management Guidance

- Any change to message types, peer/store/apply ordering, snapshot lifecycle,
  split/merge metadata, or local-read policy should update this guide.
- Changes in server/storage bridges should also be audited against this crate,
  and vice versa.
- Changes to config in `store/config.rs` or runtime reconfiguration in
  `worker/refresh_config.rs` should update both contract and operational notes
  here.

## Change-Impact Matrix

- Router/message taxonomy changes:
  inspect `router.rs`, `store/msg.rs`, `store/transport.rs`, and
  `src/server/raftkv/mod.rs`
- Peer state-machine or local-read changes:
  inspect `store/peer.rs`, `store/read_queue.rs`, `store/worker/read.rs`, and
  `src/server/service/kv.rs`
- Apply-path or callback changes:
  inspect `store/fsm/apply.rs`, `peer_storage.rs`, `store/msg.rs`, and
  `src/storage`
- Snapshot or peer-storage changes:
  inspect `peer_storage.rs`, `store/snap/*`, `store/worker/snap_gen.rs`, and
  restore/import call sites
- Split/merge or region-epoch changes:
  inspect `peer.rs`, split-check workers, PD heartbeat workers, and region
  metadata call sites
- Config or scheduling changes:
  inspect `store/config.rs`, `store/worker/refresh_config.rs`, and
  `components/batch-system`

## Review Checklist

- Does the change alter `PeerMsg`, `StoreMsg`, tick ordering, or rescheduling?
- Does it touch `peer.rs`, `peer_storage.rs`, `entry_storage.rs`, or
  `fsm/*`? Treat as correctness-sensitive by default.
- Does it affect read-index, lease renewals, or local reader delegation?
- Does it change split/merge, unsafe recovery, or replication-mode behavior?
- Does the same fix also need to exist in `components/raftstore-v2` for
  `EngineType::RaftKv2`?
- Does it move synchronous work onto a poller thread or add logging in the hot
  path?
- Does it create a new snapshot, raft log, or disk IO path without updating
  cleanup and metrics?

## Observability And Test Surfaces

- Metrics are concentrated under `store/metrics.rs`, `store/local_metrics.rs`,
  and worker metrics modules.
- Integration coverage usually lives outside this crate:
  `components/test_raftstore` is the first place to extend.
- There are also many inline tests in:
  `peer.rs`, `peer_storage.rs`, `entry_storage.rs`, `read_queue.rs`,
  `fsm/apply.rs`, `compaction_guard.rs`, `region_info_accessor.rs`, and others.

## Common Failure Modes

- stale epoch acceptance
- read served under invalid lease or progress
- missing callback completion on canceled or rerouted work
- snapshot state machine stuck in a transient state
- peer metadata drift after split, merge, or destroy
- extra CPU or blocking IO on the FSM hot path

## Reading Map And Companion Docs

Suggested reading order:

1. `router.rs`
2. `store/msg.rs`
3. `store/fsm/mod.rs`
4. `store/fsm/apply.rs`
5. `store/peer.rs`
6. `store/peer_storage.rs`
7. `store/read_queue.rs`
8. `store/worker/read.rs`
9. `store/worker/pd.rs`
10. `coprocessor/dispatcher.rs`

Companion docs:

- `repo-overview.md`
- `src/server.md`
- `src/storage.md`
- `PERFORMANCE_CRITICAL_PATH.md`
- `components/batch-system.md`

## Glossary

- Peer:
  one region replica state machine on one store
- Store FSM:
  the node-level FSM coordinating cross-region tasks
- Apply:
  the phase that applies committed raft entries to state
- Local read:
  read served without full raft round-trip when lease/progress allow
- Read index:
  raft freshness mechanism for reads
- Hibernate:
  reduced-activity peer/group mode to cut unnecessary polling

## Related Components

- `components/batch-system` supplies the FSM execution model.
- `src/server/raftkv` is the storage bridge into raftstore.
- `components/hybrid_engine` and `components/in_memory_engine` integrate via
  observers and region metadata.
