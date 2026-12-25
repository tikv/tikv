# `src/server` Maintenance Guide

## Purpose And Scope

`src/server` is the runtime-facing server stack. It owns the network edge and
service plumbing after process startup:

- gRPC request handling
- raft message transport
- snapshot transport
- status server and diagnostics
- GC worker
- lock-manager service
- debug and diagnostics services
- TTL helper services

## Architectural Views

### Runtime edge view

- gRPC service edge
- storage and coprocessor dispatch
- raft transport and snapshot transport
- status and diagnostics HTTP surface

### Service decomposition view

- KV service
- debug/diagnostics
- GC worker
- lock manager
- status server
- raft server/bootstrap bridge

## Process Lifecycle And Startup Sequencing

- This module is started by `components/server` after engines and major workers
  exist.
- Service construction order matters:
  transport, storage bridge, coprocessor endpoints, health service, status
  server, and runtime pools all depend on prior setup.
- Shutdown order must preserve callback and scheduler safety for in-flight
  requests.

Concrete runtime anchors:

- gRPC server construction:
  `server.rs`
- store bootstrap and raftstore start:
  `raft_server.rs`
- status HTTP surface:
  `status_server/mod.rs`
- primary RPC implementation:
  `service/kv.rs`

## Data Model And Metadata Contracts

- gRPC metadata such as store id and resource-group context
- server config contract for concurrency, quotas, transport, and snapshot
  settings
- region/store/cluster identity checks at service boundaries

High-risk service contracts:

- metadata-derived store-id checks
- advertised store and status addresses published through PD store metadata
- request batching and stream callback completion
- region-error and timeout mapping from storage/raftstore to RPCs

## Start Here

- `src/server/mod.rs`
- `src/server/service/mod.rs`
- `src/server/service/kv.rs`
- `src/server/server.rs`
- `src/server/debug2.rs`
- `src/server/raft_server.rs`
- `src/server/raftkv/mod.rs`
- `src/server/raftkv2/mod.rs`
- `src/server/status_server/mod.rs`
- `src/server/gc_worker/*`
- `src/server/config.rs`

## Must-Read File Order

1. `src/server/config.rs`
2. `src/server/service/mod.rs`
3. `src/server/service/kv.rs`
4. `src/server/server.rs`
5. `src/server/raftkv/mod.rs`
6. `src/server/raftkv2/mod.rs`
7. `src/server/raft_server.rs`
8. `src/server/status_server/mod.rs`
9. `src/server/gc_worker/mod.rs`

## Main Subsystems

### RPC edge

- `service/kv.rs` is the most important file in this module.
- It maps gRPC methods to storage, coprocessor, GC, and raft paths.
- It is hot-path code and should be reviewed with latency and allocation in
  mind.

### Server runtime

- `server.rs` builds and owns the gRPC server runtime and related pools.
- It wires the request service, snapshot worker, health service, and transport.

### Raft transport and storage bridge

- `raft_server.rs` owns `MultiRaftServer`, store bootstrap, and raftstore
  runtime startup.
- `raftkv/mod.rs` is the bridge between storage and raftstore.
- `raftkv2/mod.rs` is the bridge between storage and `raftstore-v2`.
- `debug2.rs` is the matching debugger surface for the `RaftKv2` path.
- Raft address resolution distinguishes a definitive PD tombstone from an
  ambiguous not-found response. A definitive tombstone is reported to the
  raftstore extension and permanently blocks new connections. Not-found is
  retryable because the store may not have registered yet and uses
  `raft_client_max_backoff`. It is also reported as a maybe-tombstone hint so
  raftstore-v2 can clean up existing peer-removal records; this hint does not
  add the store to the connection tombstone block list.

### Status and diagnostics

- `status_server/mod.rs` exposes HTTP endpoints for config, metrics, profiles,
  resource-manager state, pause/resume, and debugging.
- CPU profiles keep pprof's sampling and protobuf output, while SVG flamegraphs
  are rendered from public stack samples by inferno. Keep pprof's `flamegraph`
  feature disabled across normal and dev dependencies to avoid its legacy XML
  dependency chain.

### GC and lock manager

- `gc_worker/*` implements MVCC garbage collection and compaction filter logic.
  Its auto-compaction runner admits candidates by version/tombstone thresholds
  or estimated reclaimable bytes, and ranks admitted candidates by estimated
  reclaimable bytes from write/default-CF range properties. This keeps
  large-value regions visible even when they contain relatively few versions.
  SST table and MVCC properties cover whole files, so a small Region inside a
  large SST reports the whole file's counts. A version-count base score is
  therefore used only when the bytes can't be estimated: a write-CF SST lacks
  range properties or holds only tombstones, or the default-CF size is
  unavailable, and no reclaimable bytes were measured. A positive estimate
  that misses some SSTs still ranks by bytes: it is a lower bound in the same
  units as other Regions, while the version count is SST-wide. An admitted
  Region with range properties but no reclaimable bytes, such as one smaller
  than a range-properties sample, gets the base score of one reclaimable byte,
  so it stays a candidate but ranks below Regions with a larger measured
  estimate. Candidates with equal scores are kept in random order, so such
  Regions take turns instead of the first ones in key order winning every round.
  A Region with no garbage scores zero, even when zero thresholds admit it.
  With the compaction filter enabled, a Region whose only garbage is tombstones,
  which may come from keys outside it in a shared SST, also gets a zero base
  score. Known limitations: one unmeasurable SST, such as a tombstone-only SST,
  switches the whole Region to the version-count fallback, which still uses the
  SST-wide counts of its other SSTs. Range properties don't size tombstones, so
  with the compaction filter disabled, a Region whose keys are all deleted inside
  SSTs that also hold other keys' Puts gets the one-byte base score. When
  `mvcc-read-aware-enabled` is set, the final score adds
  `mvcc_versions_scanned * mvcc-read-weight` to the base score of any Region
  with tombstones or discardable versions, so it can raise a zero base score.
  Candidates with measured reclaimable bytes rank above candidates without
  them, whatever their scores: a version-count score is in different units and
  orders of magnitude larger, so comparing the two directly lets unmeasured
  Regions fill the bounded candidate heap. The score, including the MVCC-read
  term, orders candidates within each group. After each compaction the Region
  is scored again. If the score is still at least 80% of what it was, the
  compaction made no progress, and the Region is skipped for one check
  interval, doubling on each further compaction without progress up to one
  hour, so it can't take a slot every round.
  The default byte threshold is 384 MiB, aligned with the default
  `coprocessor.region-max-size`; it remains an independent GC setting and
  should be tuned separately for custom Region sizes. Candidates admitted through
  `redundant-bytes-threshold` force bottommost-level
  compaction so old values already at the last level can actually be reclaimed.
  Candidate execution remains single-threaded and bounded by the check interval;
  this policy improves selection but does not increase compaction throughput.
  A `NO_VALID_SPLIT_KEY` result sends a non-blocking hint that wakes this runner
  for an early full scan. All concurrent hints are coalesced into one pending
  wake-up, urgent rounds have a 30-second minimum gap, and one full-store round
  suppresses later hints observed at the same cached GC safe point. A pending
  hint is retained while the GC safe point is zero. Because the safe point is
  refreshed by the runner, a PD safe-point advance that occurs while it sleeps
  may be discovered by the next periodic round rather than by an immediate
  hint. The hint never submits per-Region work to the raftstore cleanup worker
  and never bypasses candidate evaluation or the execution-time recheck.
- `lock_manager/*` owns the live waiter-manager workers, deadlock detector, and
  RPC-facing lock-manager runtime.
- This module sits on top of the storage-side wait-queue contracts in
  `src/storage/lock_manager/*`.

## Critical Invariants

- Request methods must preserve exact callback and error mapping semantics.
- Store id / cluster id / region error checks must stay strict at service edges.
- Raft message rejection logic must stay compatible with memory-pressure policy.
- Engine-specific behavior must stay aligned when a feature spans both
  `raftkv` and `raftkv2`.
- Status-server actions must match the real runtime control plane.
- GC worker changes must preserve MVCC and safe-point correctness. On classic
  RaftKv, register the full physical key range before reading versions in
  `gc_keys` and `raw_gc_keys`. Both transactional and API V2 RawKV GC
  validate the registration after rate limiting in the shared direct-write
  helper and hold its per-batch lock through each intermediate or final write.
  Abort the remaining batch if a snapshot invalidated the read.
- When a RawKV key spans multiple write batches, resume at its first
  unprocessed version in the same read snapshot. Keep its newest version below
  the safe point if live. If deleted or expired, remove that version only after
  collecting all older versions of the key.
- Auto-compaction must estimate reclaimable default-CF bytes only from stale
  value-bearing MVCC versions. Tombstones and MVCC Delete records do not own
  default-CF values and must not inflate that estimate.
- Auto-compaction must rank by range-limited reclaimable bytes whenever range
  properties exist and the SSTs hold value-bearing versions; SST-wide version
  counts include keys outside the Region and are in different units. The
  version-count fallback is only for SSTs without range properties, SSTs with
  only tombstones, or an unavailable default-CF size, and only when no
  reclaimable bytes were measured. A version-count score must never outrank a
  measured byte score.

## Observability And Operational Signals

- gRPC service metrics and request-duration tracking
- raft transport rejection and memory-pressure signals
- raft address-resolution success, failure, tombstone, and not-found counters;
  retryable not-found warnings are emitted immediately and then rate limited
  per store while the counters continue to record every attempt
- startup-time advertised-address probe warnings and
  `tikv_server_advertise_addr_probe_failure_total`; the probe is advisory and
  uses bounded endpoint/reason labels
- status-server endpoints for config, metrics, health, and profiles
- GC and diagnostics metrics and logs, including auto-compaction candidate
  counts, score, estimated reclaimable bytes, evaluation/compaction latency,
  and split-failure hint receive/coalesce/drop/triggered-round counters

Start triage with:

- `src/server/metrics.rs`
- `src/server/status_server/mod.rs`
- request logs and slow-path logs in `service/kv.rs`
- health-controller state

## Change Management Guidance

- If request dispatch, transport semantics, status-server controls, or bootstrap
  behavior changes, update this guide in the same patch.
- Storage and raftstore boundary changes should be reviewed together with this
  module.
- If a new RPC method or control endpoint is added, document who owns the
  contract and which lower layer is authoritative for errors and callbacks.

## Change-Impact Matrix

- RPC method or callback changes:
  inspect `service/kv.rs`, storage callers, and response/error mapping
- Raft bridge changes:
  inspect `raftkv/mod.rs`, `raftkv2/mod.rs`, and `raft_server.rs`
- Status or control-plane changes:
  inspect `status_server/mod.rs`, service manager/control events, and security
  posture
- GC or lock-manager changes:
  inspect `gc_worker/*`, `lock_manager/*`, and storage-side contracts

## Review Checklist

- Does the change touch `service/kv.rs` or `raftkv/mod.rs`?
- Does it also need a matching `raftkv2/mod.rs` or `debug2.rs` change for the
  `RaftKv2` path?
- Does it change request batching, stream behavior, or backpressure?
- Does it alter memory-pressure rejection or raft append filtering?
- Does it change bootstrap or store-registration ordering in `raft_server.rs`?
- Does snapshot recovery probe the validated effective advertised addresses
  before opening its local engines and calling PD `bootstrap_cluster`?
- Does it add new status-server behavior without security or readiness review?
- Does it alter dynamic config behavior in `config.rs` or config managers?

## Observability And Tests

- Inline tests exist in `service/kv.rs`, `gc_worker/*`, `status_server/*`, and
  diagnostics modules.
- Metrics are extensive and often the fastest signal for regressions.
- Many runtime issues require end-to-end validation with a running node.
- `tests/failpoints/cases/test_gc_worker.rs::test_gc_snapshot_apply_*` and
  `test_raw_gc_snapshot_apply_*` exercise actual Raft snapshot installation
  across paused transactional and API V2 RawKV GC writes, including small
  WriteBatch snapshots, a merged target replacing source keys, and intermediate
  GC flushes. Each case transfers leadership to the recovered peer and checks
  that deleted transactional and RawKV values stay invisible.

## Common Failure Modes

- incorrect gRPC to storage error mapping
- partial stream or callback completion on errors
- startup-time bootstrap edge cases
- status-server control operations not reaching real runtime owners
- GC compaction behavior drifting from MVCC rules

Shared-lock waits report a dependency on each other blocking holder. A pending
upgrade retains its own shared member; exclude that transaction when detecting,
cleaning, and displaying wait edges. A shrinking wrapper refreshes those edges.

## Reading Map And Companion Docs

Suggested reading order:

1. `mod.rs`
2. `config.rs`
3. `service/mod.rs`
4. `service/kv.rs`
5. `server.rs`
6. `raftkv/mod.rs`
7. `raftkv2/mod.rs`
8. `raft_server.rs`
9. `status_server/mod.rs`
10. `gc_worker/mod.rs`

Companion docs:

- `repo-overview.md`
- `components/server.md`
- `src/storage.md`

## Glossary

- KvService:
  primary gRPC service implementation for TiKV RPCs
- Status server:
  HTTP surface for metrics, config, debug, and control actions
- RaftKv:
  storage bridge from transactional API into classic raftstore
- Health controller:
  shared readiness/health state exposed through gRPC and runtime services

## Related Components

- `components/server` wires this module into the process lifecycle.
- `src/storage` is the main backend for most RPC methods.
- `components/raftstore` is the backend for raft and region-level operations.
