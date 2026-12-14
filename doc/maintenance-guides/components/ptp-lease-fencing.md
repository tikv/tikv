# PTP Lease Fencing

With `raftstore.enable-ptp-lease-fence`, Classic raftstore compares the guest
clock with a Linux PTP clock to detect time lost during a VM freeze.
The clock must track elapsed time during a freeze and support the configured
sampling rate.

By default, TiKV opens `/dev/ptp` and tries `/dev/ptp_hyperv` only if
`/dev/ptp` is missing. Setting `raftstore.ptp-device-path` at startup
overrides both paths. If discovery fails, TiKV retries every 10 s. After
the first usable sample, TiKV retries the same path every second on errors
to keep the offset history tied to one clock.

## Critical Invariants

- `store/ptp.rs` runs the sampler on a dedicated single-threaded `Worker` per
  Store. After a VM resumes, readers may use pre-freeze leases until the
  sampler detects the freeze. Queuing behind other background tasks would
  delay detection. On shutdown, the Store wakes the sampler before stopping
  the worker.
- The sampler invalidates all leader leases on the Store if PTP stalls, moves
  backward, or gains at least `ptp-lease-fence-threshold` on
  `CLOCK_MONOTONIC_RAW` within a lease window. It logs one WARN per incident
  with `reason` set to `clock_stalled`, `clock_backward`, or `offset_exceeded`.
  `ptp_delta_ms` measures the change since the last usable PTP sample.
  `offset_gain_ms` is the upper bound on the gain over the lease window,
  including sampling uncertainty.
- A follower can count its first election tick immediately after a heartbeat.
  With the defaults, it can start an election after 9 s. The guest clock can
  lose nearly 50 ms without triggering the fence, so a 9 s lease could still
  appear valid then. `store/config.rs` caps the lease at the election timeout
  minus one tick and the fence threshold (`10 s - 1 s - 50 ms = 8.95 s`).
  A zero cap disables sampling and lease reads.
- A quorum round can establish a lease if the device is unavailable at startup.
  Sampling delays and I/O errors preserve both valid leases and active fences.
- Fenced leaders use ReadIndex. Once sampling stabilizes, each Region must
  start and complete a new quorum round before resuming lease reads.
- New reads must not reuse snapshots or ReadIndex batches from before recovery.
