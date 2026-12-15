# PTP Lease Fencing

Classic raftstore measures leader leases with the guest's
`CLOCK_MONOTONIC_RAW` (RAW). If RAW loses time during a VM freeze, other peers
may elect a new leader and commit writes while the old leader's lease still
appears valid. On resume, the old leader could serve stale data locally.

With `raftstore.enable-ptp-lease-fence` (off by default), one sampler per
Store compares RAW with a Linux PTP clock. The device must track elapsed
time through a freeze and support the configured sampling rate. The sampler
can revoke leases Store-wide. Each Region recovers independently.

## Lease and read flow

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

## Fencing and recovery

Suppose a leader starts a ReadIndex round at RAW time 120 ms. The VM freezes
before the leader processes the replies.

1. **Detection.** The sampler detects a clock anomaly and sets `since` to
   zero. This revokes all grants with one atomic write. Both `LocalReader`
   and the peer recheck the grant before returning a lease read. They
   discard the result if the grant no longer matches the Store's window.
2. **Fallback.** The peer skips background ReadIndex rounds used solely for
   renewal. Foreground reads still use ReadIndex and can complete without
   waiting for PTP to recover.
3. **Reopening at 150 ms.** The sampler uses the sample that triggered the
   fence as its new baseline. If the next usable sample passes the clock
   checks at 150 ms, the sampler sets `since` to 150 ms. The 120 ms round
   can still complete the original read, but it cannot renew the lease or
   accept new reads. The peer checks the batch's start time against the
   Store's `since` so concurrent reads can share a new ReadIndex round
   even after the Region's lease expires.
4. **Recovery.** A write proposed at 160 ms can renew this Region's lease
   once committed. The peer expires the old `RemoteLease` and publishes a new
   one. This advances the read delegate's `last_valid_ts`, forcing an older
   batch to acquire a fresh snapshot. Other Regions still need their own
   quorum confirmation.

## Clock sampling and lease duration

[`store/ptp.rs`][ptp] runs a dedicated single-threaded `Worker` per Store.
After a VM resumes, a reader can still use an old lease until the sampler
detects the freeze. Sharing a worker would let unrelated tasks delay that
first sample. On shutdown the Store wakes the sampler before stopping it.

The sampler waits `ptp-sample-interval` (default 1 ms) between successful
reads. RAW readings before and after each PTP read bound the offset
`PTP - RAW`. The current upper bound minus the smallest lower bound over
the lease window gives the maximum possible gain, including measurement
uncertainty. Two 30 ms gains in one lease exceed the default 50 ms threshold.

PTP stalls, backward steps and gains of at least `ptp-lease-fence-threshold`
trigger a fence. One WARN per incident reports `reason` (`clock_stalled`,
`clock_backward` or `offset_exceeded`), progress since the last usable sample
(`ptp_delta_ms`) and the maximum possible gain (`offset_gain_ms`).

A follower can count its first election tick immediately after a heartbeat.
With the defaults, it can start an election after 9 s. RAW can lose nearly
50 ms without triggering the fence, so [`store/config.rs`][config] caps the
lease at `10 s - 1 s - 50 ms = 8.95 s`. A shorter configured lease
stays unchanged. The default lease check interval is one quarter of the
effective lease. With Region hibernation enabled, renewal starts that far
ahead of expiry by default. A zero cap disables sampling and lease reads.

## Device errors and slow samples

TiKV tries `/dev/ptp` first, then `/dev/ptp_hyperv` if the first path is
missing. Setting `raftstore.ptp-device-path` at startup overrides both paths.

- An I/O error before the first comparison opens the window so a missing
  device does not force all reads through ReadIndex. Later errors preserve
  the current window, including an active fence. TiKV retries every 10 s
  until the first usable sample, then retries the same path every second
  on errors to keep the history tied to one clock.
- The sampler logs one error per series of consecutive delays at or above
  the threshold. A delay alone preserves the current window. If a PTP read
  itself takes that long, the sampler discards it. If every read at startup
  is too slow, the window stays closed and leader reads use ReadIndex.

[`test_ptp_lease_quorum_fallback_and_recovery`][test] checks read routing
during delays, I/O errors and a clock stall. It reuses the original batch ID
after recovery to verify that the reader sees the new value.

[store]: ../../../components/raftstore/src/store/fsm/store.rs
[peer]: ../../../components/raftstore/src/store/peer.rs
[lease]: ../../../components/raftstore/src/store/util.rs
[read]: ../../../components/raftstore/src/store/worker/read.rs
[ptp]: ../../../components/raftstore/src/store/ptp.rs
[config]: ../../../components/raftstore/src/store/config.rs
[test]: ../../../tests/failpoints/cases/test_local_read.rs
