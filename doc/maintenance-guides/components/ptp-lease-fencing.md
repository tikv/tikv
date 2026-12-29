# PTP Lease Fencing

Raftstore uses the guest's `CLOCK_MONOTONIC_RAW` (RAW) to time leader leases.
If RAW loses time during a VM freeze, other peers may elect a new leader and
commit writes while the old leader's lease still appears valid. On resume,
the old leader could serve stale data locally.

PTP lease fencing is off by default. On `raft-kv2`, enabling it fails
configuration validation and prevents startup. To enable it on `raft-kv`, set
`raftstore.enable-ptp-lease-fence` to `true` and specify the Linux PTP
device in `raftstore.ptp-device-path`. The device must track elapsed time
through a freeze and support the configured sampling rate. One sampler per
Store compares RAW with the PTP clock and can revoke leases Store-wide.
Each Region recovers independently.

## Lease Read Path

1. **Startup.** [`store/fsm/store.rs`][store] starts the sampler before
   initializing peers. The shared `PtpClock.since` starts at zero. While it
   stays zero, leader reads use ReadIndex. The first usable sample sets a
   baseline. A successful comparison with the next sample opens a window
   for granting leases by storing the current RAW time in `since`.
2. **Election.** [`store/peer.rs`][peer] publishes the new term but skips the
   usual initial lease. A freeze between winning the vote and processing the
   result could otherwise make old votes look like fresh confirmation.
3. **Renewal.** When a write commits or ReadIndex obtains quorum confirmation,
   [`Lease::renew_in_window`][lease] requires an open window and a request
   sent strictly after `since`. It records `since` in the Region's `PtpGrant`
   and calculates expiry from the request's send time.
4. **Local reads.** The peer shares the grant with [`LocalReader`][read] via
   `RemoteLease`. Alongside the usual lease checks, the reader verifies that
   the grant matches the current window and the snapshot was taken after it
   opened. Only the sampler reads the PTP device.

## Lease Recovery After a VM Freeze

In this example, a leader starts a ReadIndex round at RAW time 120 ms.
The VM freezes before the leader processes the replies. On resume, a
second read joins the round before the sampler detects the freeze.

1. **Detection.** The sampler detects a clock anomaly and sets `since` to
   zero. This revokes all grants with one atomic write. Both `LocalReader`
   and the peer recheck the grant before returning a lease read. They
   discard the result if the grant no longer matches the Store's window.
2. **Fallback.** The quorum replies still cover the original read. Before
   returning the second result, the peer rechecks the round. It retries
   the second read if a fence invalidated the round or the round reached
   its lease deadline. The deadline matters because the sampler can drop
   the round's baseline without changing `since`. While fenced, each leader
   read that needs ReadIndex starts its own round. The peer skips rounds
   used only for renewal.
3. **Store recovery.** The sampler uses the sample that triggered the fence
   as its new baseline. At 150 ms, the next usable sample passes the clock
   checks and the sampler sets `since` to 150 ms. The 120 ms round remains
   ineligible for batching or lease renewal. The peer treats the revoked
   lease as `Expired`, so concurrent reads can share a ReadIndex round
   started after 150 ms.
   A lease marked `Suspect` during leader transfer still prevents batching.
4. **Region recovery.** A write proposed at 160 ms can renew this Region's lease
   once committed. The peer expires the old `RemoteLease` and publishes a new
   one. This advances the read delegate's `last_valid_ts`, forcing an older
   batch to acquire a fresh snapshot. Other Regions still need their own
   quorum confirmation.

## Clock Anomaly Detection

[`store/ptp.rs`][ptp] runs a dedicated single-threaded `Worker` per Store.
After a VM resumes, a reader can still use an old lease until the sampler
detects the freeze. Sharing a worker would let unrelated tasks delay that
first sample. On shutdown the Store wakes the sampler before stopping it.

The sampler reads RAW before and after each PTP read. It discards a sample
if `after - before` reaches `ptp-lease-fence-threshold` (default 50 ms).
For each usable sample it records `offset = PTP - before`. A scheduling
delay after the device captures the timestamp leaves this offset unchanged.

The [Linux Hyper-V driver][hyperv] computes PTP time from the last host
sample plus the elapsed time measured by the VM's reference counter. If
the counter and RAW lose the same amount of time during a pause, the
offset may stay unchanged until the driver receives a new host sample.

The sampler subtracts the smallest retained offset from the current offset.
A lease can start between samples, so the previous offset remains relevant
until a lease starting at the next usable sample would expire. The sampler
uses the maximum duration allowed by the election timeout to cover Regions
created after an online lease increase.

A measured gain at or above the threshold triggers a fence. For example,
two 30 ms gains within one lease exceed the default 50 ms threshold.
PTP stalls and backward steps also trigger a fence. The sampler logs one
warning per incident. The warning includes the `reason` (`clock_stalled`,
`clock_backward` or `offset_exceeded`), PTP progress since the last usable
sample (`ptp_delta_ms`) and the measured offset gain (`offset_gain_ms`).

## Maximum Lease Duration

A follower can count its first election tick immediately after a heartbeat.
With ten 1 s ticks, it can start an election after 9 s. The [lease cap][config]
subtracts twice the fence threshold from this earliest election time.
One threshold covers measured gain below the detection limit. The other
covers measurement error in the baseline sample. With the default 50 ms
threshold, the cap is `9 s - 2 × 50 ms = 8.90 s`.

A delay before the device captures the baseline timestamp inflates the
baseline offset and can hide part of a later gain. The same delay in the
current sample increases the measured gain. The read duration check bounds
each error to less than one threshold.

For example, a 40 ms delay in the baseline sample inflates its offset by
40 ms. A lease starts just after that sample. If RAW then loses 80 ms and
the next read is immediate, the sampler measures only `80 ms - 40 ms = 40 ms`
of gain and keeps the window open. By the earliest election, RAW has
advanced `9 s - 80 ms = 8.92 s`, so the 8.90 s lease has expired.

A shorter configured lease stays unchanged. The default lease check interval
is one quarter of the effective lease. With Region hibernation enabled,
renewal starts that far ahead of expiry by default. A zero cap disables
sampling and lease reads.

## Sampling Gaps

- An I/O error leaves an open window unchanged. If the window is closed at
  startup or after a fence, the error opens a new one. Revoked leases stay
  invalid. Each Region can resume lease reads once a write or ReadIndex
  started in the new window gets quorum confirmation.
- The sampler retries the configured path every 10 s until the first usable
  sample and every second thereafter. A pause can go undetected while the
  device is unavailable. When sampling resumes, the sampler compares the
  next usable sample with the last one, if available.
- The sampler logs one error per series of consecutive sampling intervals
  at or above the threshold. A long gap alone preserves the current window.
  If every read at startup is too slow, the window stays closed and leader
  reads use ReadIndex.

[`test_ptp_lease_quorum_fallback_and_recovery`][test] covers sampling gaps,
ReadIndex retries and snapshot refresh after a write replaces a fenced grant.

## Metrics

- `tikv_raftstore_ptp_comparisons_total` increments once per comparison,
  including those that detect an anomaly. The first usable sample only
  establishes a baseline. If the counter stops increasing, check for
  device errors and slow reads even when lease admission is open.
- `tikv_raftstore_ptp_read_errors_total` counts failed attempts to open
  or read the PTP device, including retries.
- `tikv_raftstore_ptp_fence_total` counts transitions from open to fenced.
  The `reason` label matches the warning log.
- `tikv_raftstore_ptp_lease_window_open` is 1 when Regions can acquire leases
  and 0 when the window is closed. It can be 1 during a device outage.
- `tikv_raftstore_local_read_reject_total{reason="ptp_fence"}` counts reads
  that fail the LocalReader's PTP check before execution or before returning
  the result. A revoked grant takes precedence over `lease_expire` because
  the peer clears the shared expiry on the first rejection. Each rejected
  attempt counts once, even when several reads share one ReadIndex round.

[store]: ../../../components/raftstore/src/store/fsm/store.rs
[peer]: ../../../components/raftstore/src/store/peer.rs
[lease]: ../../../components/raftstore/src/store/util.rs
[read]: ../../../components/raftstore/src/store/worker/read.rs
[ptp]: ../../../components/raftstore/src/store/ptp.rs
[hyperv]: https://github.com/torvalds/linux/blob/master/drivers/hv/hv_util.c#L288-L312
[config]: ../../../components/raftstore/src/store/config.rs
[test]: ../../../tests/failpoints/cases/test_local_read.rs
