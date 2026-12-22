# Raftstore Maintenance Notes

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
<<<<<<< HEAD
- Before snapshot cleanup, invalidate overlapping transactional and API V2
  RawKV GC reads and exclude new ones until apply exits. Track physical key
  ranges to cover Region merges, SST ingestion, and WriteBatch apply.
  Drain overlapping GC writes before taking the compaction filter's ingest
  latch so a stalled write can wait for compaction.
- GC workers register the range before reading versions and validate it after
  rate limiting while holding the guard through each direct write. RawKV GC
  resumes at the first unprocessed version after an intermediate flush and
  keeps the latest tombstone or expired version until its older versions
  have been collected.
=======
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
>>>>>>> d6fcee31c9 (gc_worker, raftstore: invalidate stale GC deletes during snapshot apply (#20526))

## Log Volume And Observability

- Extra-message transport `Full` warnings are limited per poller, target store,
  and message type. The next emitted warning reports the suppressed count;
  `tikv_raftstore_extra_message_send_failure_total` counts every failure,
  including suppressed ones. Other transport failures remain at WARN.
- Network-delivered Raft local messages (`StepLocalMsg`) are logged at DEBUG
  and counted by the `step_local_msg` message-drop reason. Other Raft handling
  errors remain at WARN.
- Snapshot precheck responses use sampled INFO logs and DEBUG for the remaining
  responses. Use `tikv_raftstore_snap_gen_precheck_response_total` to compare
  passed, rejected, and ignored outcomes; log samples are not a count of events.
  Sampling must not change snapshot scheduling or precheck decisions.
