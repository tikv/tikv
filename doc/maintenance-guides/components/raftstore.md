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
