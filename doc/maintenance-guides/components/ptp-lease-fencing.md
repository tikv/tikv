# PTP Lease Fencing

With `raftstore.enable-ptp-lease-fence`, Classic raftstore uses Hyper-V PTP
to detect time lost by the guest clock during a VM freeze.

## Critical Invariants

- `store/ptp.rs` runs the sampler on a dedicated thread per Store. After a VM
  resumes, readers may still use pre-freeze leases until the sampler detects
  the freeze. Queuing the first sample behind other work in a shared pool
  would extend that window.
- The sampler invalidates all leader leases on the Store if PTP stalls, moves
  backward, or gains at least `ptp-lease-fence-threshold` on
  `CLOCK_MONOTONIC_RAW` within a lease window.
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
