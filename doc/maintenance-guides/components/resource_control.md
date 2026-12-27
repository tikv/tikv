# `components/resource_control` Maintenance Guide

## Purpose And Scope

`resource_control` owns request-level fairness and resource-isolation logic for
resource groups. It watches PD metadata, maintains group state, wraps futures
and channels with accounting, and adjusts limiters over time.

## Architectural Views

### Policy view

- resource-group definition and runtime state
- limiter implementation
- fairness and admission control policy
- PD watch/report control plane

### Runtime view

- hot-path wrappers on futures/channels
- periodic background adjustment workers
- asynchronous PD metadata synchronization

## Process Lifecycle And Startup Sequencing

- The owning process starts this subsystem from server bootstrap.
- `start_periodic_tasks` starts virtual-time maintenance, the PD watch loop,
  quota adjustment and RU reporting.
- Shutdown safety depends on the owning worker/runtime lifecycle, so long-lived
  tasks here should remain cancellation-safe and retry-safe.

Concrete runtime anchors:

- periodic-task setup:
  `lib.rs::start_periodic_tasks`
- PD watch and reload loop:
  `service.rs`
- quota adjustment:
  `worker.rs`

## Data Model And Metadata Contracts

- Resource-group definitions come from PD meta storage.
- Runtime metadata includes:
  group mode, quotas, virtual-time state, baseline usage, limiter statistics,
  admission decisions.
- Background usage reports back to PD as request-unit accounting.

Hot contracts to review carefully:

- group-name identity and default/background-group semantics
- read-policy generation, positive weights, and priority updates
- shared baseline-window accounting for foreground admission
- RU accounting inputs and report-unit interpretation

## Start Here

- `components/resource_control/src/lib.rs`
- `components/resource_control/src/resource_group.rs`
- `components/resource_control/src/resource_limiter.rs`
- `components/resource_control/src/service.rs`
- `components/resource_control/src/config.rs`
- `components/resource_control/src/worker.rs`
- `components/resource_control/src/score.rs`
- `components/resource_control/src/future.rs`
- `components/resource_control/src/channel.rs`
- `src/read_pool.rs` (external caller coupled to the read-pool contract below)
- `components/tikv_util/src/yatp_pool/fair_queue/mod.rs`

## Must-Read File Order

1. `components/resource_control/src/lib.rs`
2. `components/resource_control/src/config.rs`
3. `components/resource_control/src/resource_group.rs`
4. `components/resource_control/src/resource_limiter.rs`
5. `components/resource_control/src/service.rs`
6. `components/resource_control/src/worker.rs`
7. `components/resource_control/src/score.rs`
8. `components/resource_control/src/future.rs`
9. `components/resource_control/src/channel.rs`

## Main Responsibilities

- maintain `ResourceGroupManager`
- track per-group quotas and consumption
- wrap execution with `ControlledFuture` / `with_resource_limiter`
- watch resource-group definitions from PD meta storage
- report background RU usage back to PD
- adjust quotas and throttling behavior periodically
- expose fair scheduling and admission-control decisions to callers
- compute common CPU/IO/compaction pressure scores (`score.rs`) shared by
  background quota adjustment and foreground write throttling
- provide the legacy read controller or expose stable `GroupPolicy` handles
  to the group-fair read queue in `tikv_util`

## Important Design Points

- `service.rs` is the PD-facing control plane. It reloads resource groups,
  watches config paths, and retries on compaction or transient failures.
- `resource_group.rs` is the policy core. It contains:
  - resource group state
  - legacy virtual-time controllers for the priority pools
  - stable policy identities for the group-fair read scheduler
  - shared usage history and foreground admission decisions
- `resource_limiter.rs` is the actual limiter and statistics store.
- `worker.rs` adjusts background quota and related runtime state periodically.
  Each tick it measures CPU/IO/compaction inputs, calls
  `score::compute_resource_scores` to get `cpu_score`/`io_score`/
  `compaction_score`, uses `cpu_score`/`io_score` for its own background-quota
  adjustment, and passes `cpu_score` to
  `ResourceGroupManager::online_adjust_resource_quota` so the same signal
  drives historical foreground throttling in `resource_group.rs` and the
  read-pool autoscaler when feedback is enabled. A fixed CPU budget bypasses
  the autoscaler.
- `score.rs` is the shared pressure-scoring module. `compute_resource_scores`
  turns raw CPU/IO/compaction measurements into three independent 0-100
  scores; `pressure_fraction` maps a score onto a `[0, 1]` pressure fraction
  against caller-supplied thresholds; `ThreadGroupCpuTracker` measures CPU
  cores consumed by threads matching a name prefix (e.g.
  `UNIFIED_READ_POOL_THREAD`, `GRPC_SERVER_THREAD`) via `/proc` thread stats.
  This is the one shared code path behind both background quota adjustment
  (`worker.rs`) and foreground write throttling (`resource_group.rs`) — a
  bug here silently skews both.
- Background quota limiting is independent of priority-queue selection. A
  background limiter can throttle a task in place even when the transaction
  scheduler uses its vanilla queue.
- `ResourceController::is_customized` reflects non-default resource groups;
  background configuration is tracked separately by `ResourceGroupManager`.

## Cross-Component Contract: Unified Read Pool

With resource control enabled, TiKV constructs one pool at startup according to
`resource-control.read-scheduler`. Changing the mode requires restarting TiKV.

| Mode | Scheduling and admission | Concurrency and CPU |
| --- | --- | --- |
| `legacy` (default) | The priority pool uses `ResourceController`. `enable-fair-scheduling` enables historical Phase 0/1 ordering. `enable-read-admission-control` enables foreground admission based on group debt. | The shared Cop semaphore and the configured read-pool autoscaler retain their existing behavior. |
| `group-fair` | The queue selects a resource group by priority and weighted VT, then uses MLFQ within that group and priority. Foreground reads use queue admission and bypass historical debt. | The queue bounds live tasks and active dispatches. CPU control uses either a budget or worker scaling. Ordinary Cop requests bypass the shared semaphore. |

Without resource control, the existing unified multilevel pool remains in use.
With `resource-control.enable-read-pool-remote-penalty` (default `true`),
both RC modes charge the full reported remote cost to group VT.
Background limiters and write admission keep their own policy in either mode.

With `readpool.unified.auto-adjust-pool-size = true`, both schedulers can
adjust workers based on utilization, queue depth and the configured CPU
threshold. The online setting `resource-control.enable-read-pool-pressure-feedback`
(default `false`) also lets node CPU pressure lower the CPU target and hold
back scale-out. Legacy `enable-fair-scheduling` always enables feedback because
pressure-driven scale-in triggers Phase 1. Group-fair ignores that legacy
switch. Feedback alone never enables Phase 1 or foreground read admission.

### Group-fair implementation

The manager builds the group-fair queue with its `FairReadGroups` registry as
the `GroupProvider`. It allocates this registry only in group-fair mode.
The provider returns an `Arc<GroupPolicy>` containing canonical name, identity,
configured priority, positive weight, and retirement state. The fair queue
owns scheduling VT and the optional pool-wide CPU gate.

`Registry` owns the physical queues and `State` owns the service ledger.
Both use the stable RG generation ID. A `GroupHandle` holds the policy, YATP
task history, live-task count and dispatch count. It owns no queued tasks.
A task record keeps its original admission handle. A dispatch holds the
handle of the group serving the task, which can change to default after
retirement. All priorities of a group share committed VT and reservations.

Each RG has a mutex for its `GroupTasks`. Each business priority gets a lazy
three-level MLFQ with FIFO ordering within a level. `QueueKey` identifies a
priority and group. The group maps each queued task ID to its priority,
level and sequence for immediate cancellation. `FairTaskCell` wraps the
YATP task cell and its task record.

Read the implementation under `components/tikv_util/src/yatp_pool/fair_queue/`
in this order:

- `mod.rs`: public interfaces and the YATP push/pop adapter.
- `scheduler.rs` coordinates admission, publication, claims and service accounting.
- `task_queues.rs` owns each RG's MLFQs and cancellation positions.
- `task.rs`: TaskRecord, permit, future slot and cancellation ownership.
- `execution.rs`: TLS dispatch context and per-poll accounting.
- `cpu_budget.rs`: the mutex-protected CPU bucket and cached dispatch decision.

`GroupState` and `State` are private to the scheduler. White-box
scheduling and lifecycle regressions live in the inline `#[cfg(test)] mod tests`
at the end of `scheduler.rs`. This child module can inspect the ledger without
exposing fields to production callers.
The adapter passes a scheduling result to `execution::prepare_dispatch`; only execution
owns the prepared/active TLS and initializes dispatch clocks. CPU tests use
test-only helpers to keep the gate in sync with the balance. Keep the
remaining `pub(super)` operations scoped to this fair-queue component and
avoid adding field getters that merely duplicate shared internal records.

Keep policy constants in their owning modules: priority bounds in `mod.rs`,
VT/capacity in `scheduler.rs`, level thresholds/probabilities in `task_queues.rs`,
the wall-time slice in `task_reschedule.rs`, and refill/credit limits in
`cpu_budget.rs`. Equal durations with different purposes remain independent.
Comments should state units, ownership and concurrency constraints.

VT amounts use the `_vt` suffix.
`PollChargeGuard` consumes one `PollReservation` on drop. Dispatch teardown
consumes the outstanding reservation if a wrapped poll never started.
An inline repoll obtains a new ordinary reservation in the same dispatch.
The adapter calls `close_and_drain` to close the scheduler permanently.

Identity and update rules:

- Names are ASCII-case-insensitive. Unknown names resolve to the existing
  default handle; lookup never creates another scheduling entitlement.
- Ordinary PD updates and watch reloads update the existing handle. They must
  not create a generation or reset queue history.
- Deletion and `retain` retire the removed handle. A later create receives a
  new identity. In-flight work retains its original handle for settlement;
  the queue redirects retired queued work to default.
- Default remains available. Deleting its customized definition restores its
  default policy without retiring its identity. The queue caches this handle
  and registers its scheduling group before workers start.
- Normal finite weights equal read quota (RU fill rate in RU mode, CPU fill
  rate in raw mode). Zero quota and default's unlimited sentinel use
  `min(10 * max(10000, largest normal quota), MAX_RU_QUOTA)` instead.
  Changing this reference weight updates only special handles; ordinary
  groups keep their units and the queue retains committed progress.
- The registry serializes metadata publication. It never calls the scheduler
  or destroys tasks while holding its lock. Consumers must not call the
  provider while holding a scheduler lock that can be reentered.

Group-fair read admission and accounting:

- Foreground reads bypass the shared historical limiter's admission delay.
  Its debt/rate is not cleared, because foreground writes may still use it.
- `LimitedFuture` continues recording shared read/write usage. Keeping this
  history preserves existing write policy; splitting read and write history
  would be a separate behavior change.
- Background requests still consult their background limiter. Removing
  historical read admission must not disable background CPU/IO control.
- At RPC ingress, `ResourceGroupManager::consume_penalty` charges the
  client-reported consumption on other TiKV stores to the unified read queue
  once per incoming request (per subrequest in BatchCommands), before admission.
  It uses the legacy conversion of whole CPU microseconds plus one microsecond
  per whole write byte. For example, 1.5 ms and 200 bytes give 1,700 µs of
  equivalent service. Legacy multiplies by its quota factor. Group-fair
  divides the full service amount by the group's weight at report time.
- Group-fair applies pending decay, then adds the remote charge to committed
  VT before any later lag clamp. It updates the pool maximum and floor cap
  as for local service and reindexes every queued priority of the group.
  In-flight reservations and the local CPU budget stay unchanged. Normal
  VT decay applies. Local polls never repay the charge and later weight
  changes never reprice it.
- Remote reports retain byte-exact lookup and fall back to default for
  unknown names. In both modes, disabling the feature stops new charges
  at the next control tick and preserves accumulated VT. Write accounting,
  foreground base costs and admission limits are independent.
- `readpool.unified.cpu-control` selects the group-fair control mechanism at
  startup. Neither legacy nor the default group-fair mode, `dynamic-threads`,
  creates a shared read-pool CPU bucket. Only the legacy priority pool changes
  phases or releases scheduler backpressure. Automatic adjustment is off by
  default. Disabling it restores the configured worker count and leaves the
  budget disabled.
- Explicit `cpu-control = "cpu-budget"` fixes parallelism at `max-thread-count`,
  ignoring automatic scaling and `cpu-threshold`. Even `read-cpu-ratio = 1.0`
  enforces the process quota. The minimum refill interval defaults to 10 ms.
- Both modes measure poll CPU and settle wall-time VT. Temporary scaling
  changes the YATP worker target and the fair queue's dispatch limit together.
  Live capacity follows configured workers, even if the per-worker limit
  changes while the pool is scaled down.
- YATP prestarts surplus physical workers for online growth, and its Custom
  queue can be popped before those workers park. The fair queue therefore
  claims a slot under the scheduling lock. The limit is
  installed before workers start and updated by `scale_pool_size`. Only
  `Dispatch::drop` releases a slot; inline repolls and cancellation of a running
  task do not release it early. Lowering the bound lets current dispatches
  finish but blocks new ones until below the new limit. A full bound returns
  `Pending` with a 1ms retry, while `has_ready_task` still signals queued work
  to the current runner for preemption. Online growth retains YATP's wake
  behavior: new submissions or worker turnover activate the additional threads.
- Dispatch picks the highest runnable business priority. The ordinary winner
  minimizes published committed VT plus reservations.
  Each nonempty `(priority, group_id)` has a ready-index entry. Selecting a
  level and reserving its slice update every runnable priority of that group
  under one lock. The next worker sees the reservation across priorities.
  Lower-priority work remains visible to eviction when its group also has
  queued higher-priority work.
- `readpool.unified.mlfq-advance-window` defaults to zero. A positive window
  partitions the ready index by level-0 eligibility at that priority.
  `random` requires published level-0 work. Both round-robin policies require
  the next claim to serve level 0 after skipping empty levels. Each key
  belongs to exactly one partition. A cursor change or publication/removal
  at any level can move a key even if its rank stays the same.
  Eviction still considers both partitions in descending key order.
- If the ordinary winner is outside the level-0 partition, compare it with
  the first level-0 group at the same business priority. Refresh both before
  advancing. The rank gap must be strictly below the window divided by the
  larger weight. Skip the advance if the candidate needs a lag clamp or
  one more cooperative slice would exceed the skipped group's lag allowance.
  An advance changes selection only. Precharge and actual service are
  accounted at the selected group's normal weight.
- `readpool.unified.mlfq-max-consecutive-advances` (1–255, default 2) limits
  consecutive advances across workers at each business priority. At the
  limit, the next successful claim at that priority follows VT order.
  Every ordinary claim resets its priority's count. Retries and inline
  repolls leave it unchanged. This bounds consecutive advances in dispatches,
  with no wall-time guarantee for an individual group. Multiple workers can
  advance the same group concurrently. Each selection includes all outstanding
  reservations in the group's rank. If the first candidate is ineligible,
  dispatch the ordinary winner.
- The pool tracks the largest committed VT reached by a settled poll or
  remote charge. All business priorities share this maximum and each RG's
  VT. Retiring a group never moves the maximum backwards. Work at a higher
  priority can advance the floor for other groups at lower priorities.
- `readpool.unified.idle-service-lag-half-life` sets the wall-time interval
  for halving the gap to the sampled maximum. It defaults to 2 s and takes
  whole seconds. Zero disables decay, leaving the weighted lag limit intact.
  Despite the historical setting name, all groups decay equally. A group
  cannot retain more credit simply by keeping one task queued at tick time.
  Reservations stay separate. Charge service from a poll that spans a tick
  in full at settlement.
- The existing 1 s timer calls `ResourceGroupManager::advance_min_virtual_time`.
  Each half-life the scheduler samples the maximum and one-slice cap under
  the state lock, without walking any groups. A delayed timer uses the latest
  sample for all missed periods. The reference `M` is the VT of a never-used
  group. It starts at zero and moves to `min(cap, ceil((M + max_vt) / 2))`.
  For a group below the cap, the new VT is
  `min(cap, M_new + floor((VT - M_old) / 2))`. Groups already above the
  cap keep their VT. This halves the gap up to rounding while preserving
  the order of settled VTs. Replay the sampled caps on demand. Using only
  the latest cap would make intermediate queue edits change the result.
- The cap never decreases. Once a VT is below it, the unsigned distance to
  `M` loses at least one bit per period and vanishes within 128 periods.
  Keep 129 shared snapshots, including the starting point. An older group
  above the oldest retained cap could not have moved before that sample.
  Other older groups have already converged to the latest reference.
- A stale ready key is a lower bound. Refresh the head before claiming it.
  If decay raises its rank, reindex all its ready priorities and retry.
  A refreshed minimum leads its partition even against stale keys. Reservations
  can change the winner because they do not decay. Global eviction needs
  the largest rank at the lowest eligible priority, so refresh ready groups
  once on the first global eviction after a tick. Local eviction and
  cancellation only update the affected group. Draining the pool leaves
  missed ticks pending for any poll that settles after shutdown.
- On publication, selection (including inline repolls) and settlement,
  clamp committed VT from below. The usual floor is
  `max(0, max_vt - lag / weight)`. The lag is configured by
  `readpool.unified.max-idle-service-lag` and defaults to 1 s of service.
  As in CSE, select by published rank before clamping the winner. Other
  groups keep their keys until touched. Apply the floor after recovering
  decayed VT. A gap far above the limit can stay at the limit for multiple
  half-lives because the timer does not clamp individual groups.
- One local or remote charge to a light group can advance VT by more than
  another group's entire lag. Limit the floor for all groups, including
  arrivals, to preserve their turns. Only a new maximum updates this limit.
  For the charge that set it, take the larger of its starting committed VT and
  `max_vt - MAX_TIME_SLICE / charging_weight`. Keep the limit monotonic.
  A group still catching up must never raise the limit for a peer.
  Apply the sampled limit to increases from decay.
  With equal weights and lag of at least a slice the usual floor always
  applies. With zero lag the one-slice safeguard still applies during
  contention. Reset the limit to the maximum on the first publication
  after the queue and all dispatches have drained.
- A reservation changes ordering only. Settle each poll by removing its own
  reservation, clamping committed service, adding measured wall time divided
  by the weight captured at dispatch, then advancing the pool maximum.
  Sample wall time before CPU accounting. Keep all other reservations intact
  even if the floor moved during the poll. Cache the weighted lag, advance
  window, slice and precharge together. Refresh them on weight changes
  without repricing past service or outstanding reservations.
- The window limits historical catch-up. Multiple returning groups can
  still consume their individual allowances together. Check mixed weights
  and concurrent returns separately from equal-weight latency tests. The
  policy gives no hard delay bound or exact quota guarantee.
- The internal scheduler task ID identifies one live task for lookup and
  cancellation. The reusable MLFQ history task ID tracks accumulated task time
  across priorities of the same group.
- `readpool.unified.mlfq-policy` selects the initial level within each
  (group, business priority). All policies skip empty levels cyclically
  and keep the 5 ms and 100 ms demotion thresholds.
  - `random` (default) draws after group selection. Set `mlfq-level0-percent`
    for ordinary claims (default 80) and `mlfq-advance-level0-percent` for
    advances (default 90). Both accept 1–99. Levels 1 and 2 split the rest
    4:1, so even an advance can serve a lower level.
  - Both round-robin policies use four repeats of `0 0 0 0 1` followed by
    `0 0 0 0 2`. This gives 20/4/1 claims when all levels stay nonempty
    and 20/0/5 when only levels 0 and 2 stay nonempty. These counts describe
    dispatch opportunities. Actual service time depends on poll durations.
    Leave both percentage settings at their defaults.
  - All workers share one cursor per (group, business priority). Check the
    published counts **before** a successful claim. If several levels
    compete, advance one slot. With one level, `round-robin` freezes the
    cursor and `round-robin-reset` returns it to the first slot, favoring
    newly arriving short work after a run of scans. Update the cursor and
    ready index under the same lock as the reservation for both ordinary
    and advance claims. Retries, cancellation, migration and inline repolls
    do not consume a slot.
- CPU ratio, per-RG base capacity, precharge, lag, half-life and MLFQ selection
  are startup settings. Global capacity follows configured workers times tasks
  per worker, and online changes update the queue shared by existing handles.
- `has_ready_task` reads only the atomic queued-nonempty hint. It may request
  preemption even when the CPU budget or dispatch slots are exhausted. Publish
  the hint under the scheduler lock after queue changes, without exposing the
  temporary empty state of a retirement transfer. While CPU limited, `pop` can
  return a timed Pending on a positive hint. Always confirm Empty under the
  lock, including during parking validation, to avoid an indefinite sleep.
  The hint follows the number of published, unclaimed entries in `State`.
  A single publication can add several entries. A migration preserves depth.
- A synchronous requeue may reuse its TaskRecord from ACTIVE only when both the
  scheduler ID and pool identity match. Release TLS borrows before touching
  wakers/history; the final locked enqueue still checks closed, cancelled and
  released. External and asynchronous submissions retain the registry lookup.
- The CPU mutex serializes refill, capping and charging. Before unlocking,
  publish changes to the blocked flag and the next refill deadline together
  in one `AtomicU64`. Both open and blocked decisions expire at that deadline.
  Recheck with a fresh clock under the mutex on expiry. Check debt at poll
  entry even on inline repolls that bypass `pop`. A normal time-slice yield
  can repoll inline, so debt requires `yield_to_scheduler`.
- Sample wall time and thread CPU once at settlement, before taking either
  accounting lock. Charge the entire poll to the optional bucket, then settle
  VT separately. A long synchronous poll can overshoot the budget until it
  returns. Preserve fallback accounting for internal tasks and early cancellation.

Queue concurrency in `tikv_util::yatp_pool::fair_queue`

- Hold a registry read guard across insertion and publication, or across
  selection and physical removal. Release the group mutex before locking
  the scheduler. Consumers release the scheduler mutex before taking the
  group mutex. This lets unrelated queues progress concurrently.
- An insertion gets a sequence under its group mutex. Each priority and
  level has a separate sequence. Publishing sequence N covers all earlier
  insertions in the same FIFO. A slower producer that arrives later at
  the scheduling lock cannot publish the same task twice. Never reset the
  sequence on empty. Cancellation removes an entry without rewinding it.
- Each worker claims one published entry from one level when it reserves
  service. It takes the oldest remaining entry at that level under the
  group mutex. Concurrent claims on the same level may finish in either
  order. Selection reserves VT before physical removal. The wrapped poll
  measures service from poll entry.
- Cancellation, eviction, retirement transfer and drain take the registry
  write lock. They see neither pending publications nor incomplete claims.
  Use exclusive access to edit queues directly. Destroy tasks after releasing
  the locks. Never call an RG provider or task destructor during parking.
- Admission reserves the group slot first and rolls it back if the global
  reservation fails. An eviction can only free a strictly lower priority
  admitted task charged against the limiting cap. After a shrink, skip
  eviction if removing one task would still leave no capacity.
- Task records are sharded by scheduler ID. A record remains reachable
  across I/O. Lookup releases its shard lock before queue operations.
  Snapshot depth and reservation totals are maintained incrementally.
  Live tasks and active dispatches are independently sampled counters.

Permits weakly reference task records. Each task record weakly
references the task's `FutureSlot`. A slot owns a boxed pinned future behind a
per-task mutex. Cancel uses `try_lock`, never waits for a running poll, and
drops extracted futures outside locks to break IO-waker retention cycles.
Do not replace this with a strong TaskRecord-to-future ownership cycle or run
future destructors under the scheduler lock.

YATP may call `FairQueue::pop` inside `park.validate` while holding a
`parking_lot` bucket lock. Releasing the scheduler lock does not release that
outer lock. `pop` must not invoke the provider, task-history helpers, cancellation,
or task/waker destructors. Retired queued entries move directly to the cached
default RG's queue at the effective priority, retaining their TaskRecord and
original live-capacity ownership,
MLFQ level/history, and schedule time. They rejoin priority/VT selection before
dispatch. A canceled entry is cleaned up by its cancellation owner or runner
outside the parking callback.

Implementation and validation details are in
[`resource-control-read-pool.md`](../../design/resource-control-read-pool.md).

## Noisy-Group Selection

Detection runs once per quota-worker tick in `online_adjust_resource_quota_at`,
before `adjust_group_throttling`. The verdict identifies the groups for
historical foreground admission. The per-group rate falls 15% per engaged
tick and grows 10% per recovery tick. With legacy fair scheduling enabled,
CPU-driven pool scale-in can also put noisy groups in Phase 1. The autoscaler
clears the marks when the pool recovers to its core size or auto-adjustment
is disabled. The group-fair queue schedules independently of this verdict.
The quota worker uses `normal-control-interval` (10s by default) while quiet
and `overloaded-control-interval` (5s) while loaded.

Write admission enables noisy-group reporting in either mode. In legacy mode,
enabling either read protection also enables reporting. With reporting
disabled, `noisy_group_names` returns an empty list so clients can clear an
earlier verdict. The names reflect shared historical read/write usage.

The fair read queue skips the client's whole-pool FIFO `busy_threshold`
estimate even when no group is classified as noisy: another group's backlog
does not predict this request's position under weighted RG scheduling and
MLFQ. Live-task caps, background admission and the chosen CPU control still
apply. Legacy mode uses the estimate unless read protection is active and the
manager has identified a noisy group. Non-RC pools retain the estimate-based
rejection. The aggregate wait gauge describes whole-pool backlog.

`select_noisy_groups(cpu_score)`:

- `survey_groups` makes one pass over the per-group trackers. A group is a
  candidate when it is above its own baseline by more than `baseline_burst_pct`
  (default 20%) and has been for `MIN_ENGAGE_TICKS` ticks.
- Candidates rank by *excess* (rate above baseline) — what identifies the group
  that changed, not the group that is merely large. Ties break on name, since
  candidates arrive in `DashMap` order and would otherwise vary per restart.
- `take_biggest_movers` takes from the top until credited relief covers
  `total_usage * (cpu_score - fg_cpu_throttle_threshold) / 100` — a tick barely
  over the threshold names only the worst offender, a saturated one reaches
  further down. Candidates below `TAIL_EXCESS_RATIO` (10%) of the top excess
  are spared, and the top candidate is always taken unless something is
  already held.
- Groups held by historical admission or legacy scheduling stay named.
  Crediting their whole share toward the target keeps pressure on the known
  offenders when throttling has already lowered their observed usage.

Baselines are *quiet-window* frozen, not rolling: a group's baseline updates
after a full window of quiet samples (CPU below 85% of the foreground
threshold), so the reference does not drift upward during an overload.
Recovery starts below 90% of that threshold, and the cached verdict clears
once pressure has cleared and the active controls have released their groups.

What a *missing* baseline means is the operator's call, and it is the only
thing separating the first two policies below. `candidate_baseline` is the sole
interpreter of `noisy_detection`: it answers both "is this group a candidate"
and "what baseline is its excess charged against". `refresh_trackers` gathers
statistics only and never sees the policy — it advances two policy-free
counters, `over_baseline_ticks` and `active_ticks`, and each policy reads
whichever one it rests on. A new policy is therefore one arm in one `match`.

`noisy_detection` (`NoisyDetection`, default `baseline-fallback-current-usage`)
picks the ranking key:

- `baseline` — furthest above its own quiet baseline. Names the group that
  changed. A group whose quiet window has not elapsed has no baseline and is
  never a candidate, so an overload driven entirely by a group with no history
  goes unattributed and nothing is throttled.
- `baseline-fallback-current-usage` — as `baseline`, except a missing baseline
  reads as zero, so every bit of such a group's usage counts as excess and it
  ranks on current usage. Keeps a node with no history protected, which is why
  it is the default: excluding a fresh group hid the culprit during its ramp.
- `current-usage` — largest consumer right now, no history. Nothing to go
  stale, but the legitimately largest tenant is blamed every time.

Baselines are recorded under every policy, including `current-usage`, so a
switch takes effect on the next tick rather than waiting a quiet window for
history to reappear.

`tikv_resource_control_effective_noisy_detection{policy=...}` reads 1 for the
policy in force, which is how you confirm an online change landed. It is the
configured policy: the fallback is per group, not node-wide, and a group
currently falling back is the one whose
`tikv_resource_control_group_ru_baseline` reads 0.

Accounting knob: `request_base_cost_micros` (default 40µs) is a fixed arrival
charge, added to a group's foreground tracker once per request at the gRPC
handler entry — before admission control, so a rejected request still pays, and
skipped for background-routed requests, which their background limiter meters.
It is cached outside the config lock and re-read by `refresh_cached_config` on
each control tick, so a config change lands within one tick. `RuTrackerSlot`
shares the open-bucket atomic counter to avoid its per-group mutex on ordinary
recording. This ledger contains synchronous poll wall time and the fixed
arrival charge, not measured thread CPU. The arrival charge does not add
limiter debt and does not charge the new read scheduler's wall-VT or CPU gate.

## Background Egress Limit (`bg-egress-limit`)

`resource-control.bg-egress-limit` caps the response bytes that background
reads send out per node. It is an `egress_limiter` token bucket on the shared
background `ResourceLimiter`, next to its CPU, IO and write-IO limiters.
`worker.rs::adjust_egress_limit` sets its rate from the config each tick; the
rate is absolute and does not scale with utilization, and 0 means unlimited.

How it is enforced:

- Charged where the response is built: callers pass the same bytes they report
  through `record_network_out_bytes` to
  `resource_limiter.rs::update_background_egress` (unary coprocessor in
  `src/coprocessor/endpoint.rs`, and the transactional KV reads in
  `src/storage/mod.rs`). Charging only builds debt; it never sleeps.
- A coprocessor request with batch tasks is charged once, for the data its
  response returns, when that response is committed: in
  `batch.rs::account_returned_response` when results are merged, and in
  `Endpoint::parse_and_handle_unary_request` when they are not. Its top task and
  children are not charged as they finish, so a later task of the same request
  never waits at admission for the request's own buffered output, and a request
  that times out is not charged for data it never returns.
- Repaid only at background read admission: `ResourceLimiter::admission_delay`
  adds the egress debt when `is_read` and the limiter is background, and
  `src/read_pool.rs::admission_and_enqueue` waits for it before the yatp
  enqueue.
- The admission wait, for egress as for CPU/IO debt, is bounded by the request
  deadline for coprocessor requests (`src/coprocessor/endpoint.rs`) and
  transactional KV reads (the `admission_deadline` of
  `ReadPoolHandle::spawn_handle`). A read whose deadline passes is dropped
  before it enters the pool, releasing its admission delay slot, and fails
  with `DeadlineExceeded`. Raw KV reads are not bounded.

Invariant: egress debt stays out of `ResourceLimiter::consume`. Backup and
ImportSST pay CPU/IO debt through `LimitedFuture` (which calls `consume`), and
background writes are admitted with `is_read = false`, so none of them wait for
egress debt they do not create. Adding egress to `consume` or to write
admission would make a background scan throttle them.

Scope and known gaps:

- A request is background only if its task type is listed in its group's
  `BACKGROUND=(TASK_TYPES=...)`, or in the `default` group's when its group has
  no background settings. Otherwise nothing is charged or paced.
- Streaming coprocessor and raw KV responses are not charged, though those
  reads still wait at admission. Streaming bytes are counted separately.
- Point gets merged from `BatchCommands` (`batch_get_command`) use the limiter
  of the first get for the whole batch (#20112).
- Reads on a non-unified read pool are charged but never wait, since
  that pool has no admission gate; `TikvConfig::validate` warns about it.
- It is a soft limit. Admission only sees debt that is already charged and a
  delayed read does not check again, so the short-term excess is about one
  second's worth of the rate plus the responses of the background reads in
  flight.

Signals:

- `tikv_resource_control_background_resource_consumption{type="egress"}`:
  charged bytes, counted even when the limit is 0.
- `tikv_resource_control_background_egress_wait_duration_seconds`: egress debt
  background reads waited for at admission, i.e. whether the limit binds.
- `tikv_resource_control_background_egress_uncharged_bytes_total`: background
  streaming bytes the limit does not cover.
- `tikv_resource_control_background_quota_limiter{type="egress"}` is only the
  configured rate, not evidence that it binds.
- `worker.rs::check_egress_limit_active` warns once when the limit is set and
  no group has any background task type. It stays quiet when some group has
  one, even if the group serving a job lacks its task type; zero egress
  consumption during a background job is the sign of that.

## Critical Invariants

- Group configuration must converge safely when PD watch streams restart or the
  watch revision is compacted.
- Accounting paths must remain cheap because they can sit on hot request paths.
- Admission control and fair scheduling must degrade specific traffic classes,
  not accidentally all traffic.
- Dynamic config updates must alter runtime behavior, not only the stored config
  value.
- Background-group reporting must not silently double-count or regress versioned
  limiter statistics.
- Background egress debt is repaid only at background read admission, never in
  `ResourceLimiter::consume` or write admission (see "Background Egress Limit").

## Observability And Operational Signals

- limiter and scheduling metrics in `metrics.rs`
- logs on PD watch/reload failures, compaction restarts, and config loads
- RU reporting cadence and background-group behavior
- background egress consumption, wait, and uncharged-bytes metrics (see
  "Background Egress Limit")
- noisy-detection policy, live usage, quiet baseline, and finite write-limit
  gauges for the historical policy
- The process-level `tikv_yatp_fair_pool_*` metrics in
  `tikv_util/src/yatp_pool/metrics.rs` report actual poll CPU/wall time, poll
  duration, CPU-gate Pending attempts, global/group capacity rejections, and
  eviction. They have no RG labels and do not report precharge as consumed CPU.
  Workers buffer poll CPU, wall time, duration and CPU-gate counts locally,
  flushing on the runner's one-second activity tick, before parking, and at thread exit.
  Budget debits and VT settlement remain immediate.
- `READ_POOL_CPU_VEC` publishes measured CPU and the active controller's
  target. Dynamic scaling also records historical and baseline CPU.

Start triage with:

- `metrics.rs`
- `service.rs` watch/reload logs
- `worker.rs` quota-adjustment logic

## Change Management Guidance

- If policy knobs, admission behavior, or PD metadata contracts change, update
  this guide in the same patch.
- If callers in storage/server/batch-system start depending on new semantics,
  update both ends of the contract.
- Fairness or admission changes should come with before/after reasoning about
  who gets delayed, who gets rejected, and under which pressure signal.

## Change-Impact Matrix

- PD watch or config reload changes:
  inspect `service.rs`, PD client interactions, and caller assumptions about
  convergence
- Read fairness or metadata-lifecycle changes:
  inspect `resource_group.rs`, `tikv_util::yatp_pool::fair_queue`, and
  `src/read_pool.rs`; test ordinary updates, reload, delete/recreate, fallback,
  and in-flight settlement separately
- Write baseline changes:
  inspect `resource_group.rs`, `resource_limiter.rs`, and storage consumers
- Request admission or delay/reject changes:
  inspect `future.rs`, `channel.rs`, `src/server/service/kv.rs`, and
  `src/storage`
- Background RU reporting changes:
  inspect `worker.rs`, limiter statistics, and PD-facing reporting contracts
- Background egress changes:
  inspect `resource_limiter.rs`, `worker.rs`, read admission, and response
  accounting in coprocessor/storage; never move this debt into write admission
- Noisy feedback or arrival-accounting changes:
  inspect `resource_group.rs`, `config.rs`, RPC handler calls to
  `consume_penalty`, and client health reporting in both scheduling modes
- Config knob changes:
  inspect `config.rs`, runtime update sites, metrics, and reviewer-facing docs
- Pressure-scoring changes (`score.rs`):
  inspect both consumers — background quota adjustment in `worker.rs` and
  foreground write throttling in `resource_group.rs` — since they share
  the same `cpu_score`/`io_score`/`compaction_score` computation
- Read provider or admission changes:
  inspect `resource_group.rs` and `src/read_pool.rs`; update this guide's
  "Cross-Component Contract" section and the design document together

## Review Checklist

- Does the change affect `watch_resource_groups`, reload, or retry behavior?
- Does it preserve read policy identity on update/reload and retire it on
  deletion? Does it change priority ordering or write baseline logic?
- Does it change request rejection versus delay behavior?
- Does it change accounting units or resource-cost interpretation?
- Does it create lock contention in the hot path?
- Does it update metrics and tests for new scheduling outcomes?
- Does it touch `score.rs`? If so, does it affect both the background
  (`worker.rs`) and foreground write (`resource_group.rs`) consumers as
  intended?
- Do legacy reads still honor the admission setting and group-fair reads
  bypass historical debt while preserving write and background delay?
- Does it preserve the distinction between the new read policy weight and the
  legacy inverse-quota factor used by other pool controllers?

## Observability And Tests

- Metrics live under `metrics.rs` and within the group/limiter code.
- Many unit tests are inline in:
  `future.rs`, `service.rs`, `worker.rs`, `channel.rs`, `resource_limiter.rs`,
  `score.rs`, and — for detection, throttling and the read-pool contract —
  `resource_group.rs`.
- Changes should usually be validated together with the call sites in
  `src/server`, `src/storage`, `components/batch-system`, and (for
  read-provider / admission changes) `src/read_pool.rs`.

## Common Failure Modes

- watcher stalls after compaction or transient PD errors
- starvation due to incorrect priority or baseline math
- too-aggressive shedding that impacts non-target traffic
- silently stale background-limiter reporting
- dynamic-config changes that fail to take effect operationally
- transient `/proc` read failures in `ThreadGroupCpuTracker` corrupting the
  next tick's CPU delta baseline (see `score.rs`)
- replacing a read policy handle during a PD reload and accidentally granting
  fresh queue progress
- clearing shared foreground limiter debt when disabling read admission,
  thereby changing write admission

## Reading Map And Companion Docs

Suggested reading order:

1. `lib.rs`
2. `config.rs`
3. `resource_group.rs`
4. `resource_limiter.rs`
5. `service.rs`
6. `worker.rs`
7. `score.rs`
8. `future.rs`

Companion docs:

- `repo-overview.md`
- `src/server.md`
- `src/storage.md`
- `src/read_pool.rs` — no dedicated guide yet; see "Cross-Component Contract:
  Unified Read Pool" above for the API surface it depends on here

## Glossary

- RU:
  request unit used for resource accounting
- Baseline:
  shared historical usage reference for foreground admission
- Admission control:
  delay or reject logic under pressure
- Virtual time:
  scheduling progress notion used to compare group fairness state
- Resource score (`cpu_score`/`io_score`/`compaction_score`):
  0-100 utilization percentages from `score::compute_resource_scores`, shared
  by background quota adjustment and foreground write throttling
- Pressure fraction:
  a score mapped to `[0, 1]` via `score::pressure_fraction` against a
  caller-supplied `(start, end)` threshold range for background throttling
- Read group generation:
  a stable scheduler identity spanning ordinary policy updates; deletion
  retires it and a later create obtains a new identity

## Related Components

- `src/server/service/kv.rs` consumes resource-group context at the RPC edge.
- `src/storage` uses resource-control metadata and limiters during scheduling.
- `src/read_pool.rs` selects the unified read scheduler at startup and wires
  its admission, queue and CPU controls.
- `components/batch-system` integrates with priority-aware execution.
