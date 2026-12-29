// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Revoke leader leases when the PTP clock gains time on
//! the guest's monotonic raw clock or stops advancing.

use std::{
    collections::VecDeque,
    fs::File,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver},
    },
    time::Duration,
};

use tikv_util::{
    DeferContext, error, info,
    time::{Timespec, monotonic_raw_now},
    warn,
    worker::Worker,
};

use super::{
    Config,
    metrics::{PTP_COMPARISONS, PTP_FENCE, PTP_LEASE_WINDOW_OPEN, PTP_READ_ERRORS, PtpFenceReason},
};

// The raw clock measures uptime and fits into u64 nanoseconds.
fn nanos(ts: Timespec) -> u64 {
    ts.sec as u64 * 1_000_000_000 + ts.nsec as u64
}

#[derive(Debug, Default)]
pub struct PtpClock {
    // Zero fences all grants.
    since: AtomicU64,
}

impl PtpClock {
    /// Returns the RAW time in nanoseconds when the Store began allowing
    /// lease grants. Returns `None` at startup before grants are allowed
    /// or while the Store is fenced.
    fn grant_since(&self) -> Option<u64> {
        let since = self.since.load(Ordering::Acquire);
        (since != 0).then_some(since)
    }

    /// Returns the Store's `since` only if the proposal started strictly
    /// after it. Lease renewal records this value in the Region's grant.
    /// ReadIndex batching only needs to know if the pending round qualifies.
    pub(super) fn check_proposal_time(&self, propose_time: Timespec) -> Option<u64> {
        self.grant_since()
            .filter(|&since| nanos(propose_time) > since)
    }

    // Only the sampler writes the cutoff. Return whether admission changed.
    fn set_open(&self, open: bool) -> bool {
        if self.grant_since().is_some() == open {
            return false;
        }
        let since = if open { nanos(monotonic_raw_now()) } else { 0 };
        self.since.store(since, Ordering::Release);
        PTP_LEASE_WINDOW_OPEN.set(i64::from(since != 0));
        if open {
            info!("PTP leader lease admission opened");
        }
        true
    }

    pub(super) fn start(
        cfg: &Config,
        on_stop: &mut Vec<Box<dyn FnOnce() + Send>>,
    ) -> Option<Arc<Self>> {
        if !cfg.enable_ptp_lease_fence {
            return None;
        }
        // Expose zeroes before the first sample.
        lazy_static::initialize(&PTP_COMPARISONS);
        lazy_static::initialize(&PTP_READ_ERRORS);
        lazy_static::initialize(&PTP_FENCE);
        PTP_LEASE_WINDOW_OPEN.set(0);
        let mut sampler = Sampler::new(cfg);
        let clock = sampler.clock.clone();
        if sampler.lease_cap_ns == 0 {
            warn!("using quorum reads because the PTP margin leaves no time for a local lease");
        } else {
            let interval = cfg.ptp_sample_interval.0;
            let path = cfg.ptp_device_path.clone();
            let (stop, rx) = mpsc::channel();
            // Only the sampler runs on this worker, so it can block between
            // reads without queuing behind other work after a VM resumes.
            let worker = Worker::new("ptp-lease-monitor");
            worker.spawn_async_task(async move { sampler.run(rx, interval, &path) });
            let guard = DeferContext::new(move || {
                // Wake the sampler before stop waits for it to exit.
                drop(stop);
                worker.stop();
            });
            on_stop.push(Box::new(move || drop(guard)));
        }
        Some(clock)
    }
}

#[derive(Clone, Debug)]
pub(super) struct PtpGrant {
    pub(super) clock: Arc<PtpClock>,
    pub(super) since: u64,
}

impl PtpGrant {
    /// Recheck this grant before returning a local read. A fence invalidates
    /// the grant even after the Store resumes granting leases.
    pub(super) fn is_lease_fenced(&self) -> bool {
        self.clock.grant_since() != Some(self.since)
    }

    /// A local read needs both an unfenced grant and a snapshot taken
    /// strictly after `since`. The caller checks lease expiry separately.
    pub(super) fn allows_read_at(&self, ts: Timespec) -> bool {
        !self.is_lease_fenced() && nanos(ts) > self.since
    }
}

struct Sample {
    ptp: i128,
    offset: i128,
}

struct Offset {
    value: i128,
    // RAW time of the next usable sample.
    end: u64,
}

struct Sampler {
    clock: Arc<PtpClock>,
    threshold_ns: u64,
    lease_cap_ns: u64,
    min_offsets: VecDeque<Offset>,
    last_sample: Option<Sample>,
    // Report an anomaly on the first comparison even if grants never opened.
    startup: bool,
}

impl Sampler {
    fn new(cfg: &Config) -> Self {
        // Use the election cap to also cover peers created after an online
        // increase of the configured lease.
        let threshold = cfg.ptp_lease_fence_threshold.0;
        Self {
            clock: Arc::default(),
            threshold_ns: u64::try_from(threshold.as_nanos()).unwrap_or(u64::MAX),
            lease_cap_ns: u64::try_from(cfg.ptp_lease_cap().as_nanos()).unwrap_or(u64::MAX),
            min_offsets: VecDeque::new(),
            last_sample: None,
            startup: true,
        }
    }

    fn observe(&mut self, before: u64, ptp: i128, after: u64) {
        // Keep the measurement error below the margin in Config::ptp_lease_cap.
        if after - before >= self.threshold_ns {
            return;
        }

        let offset = ptp - i128::from(before);
        let Some(previous) = self.last_sample.replace(Sample { ptp, offset }) else {
            return;
        };

        // Several small gains can add up over the lifetime of one lease.
        let gain = offset - self.update_min_offset(previous.offset, after);
        let delta = ptp - previous.ptp;
        let anomaly = match delta {
            0 => Some(PtpFenceReason::clock_stalled),
            ..0 => Some(PtpFenceReason::clock_backward),
            _ if gain >= i128::from(self.threshold_ns) => Some(PtpFenceReason::offset_exceeded),
            _ => None,
        };
        let changed = self.clock.set_open(anomaly.is_none());
        if let Some(reason) = anomaly {
            // Keep only the current sample as the baseline for recovery.
            self.min_offsets.clear();
            if changed {
                PTP_FENCE.get(reason).inc();
            }
            if changed || self.startup {
                warn!("PTP clock anomaly detected, fencing leader leases";
                    "reason" => reason.get_str(),
                    "ptp_delta_ms" => delta as f64 / 1_000_000.0,
                    "offset_gain_ms" => gain as f64 / 1_000_000.0,
                    "threshold_ms" => self.threshold_ns as f64 / 1_000_000.0);
            }
        }
        self.startup = false;
        PTP_COMPARISONS.inc();
    }

    // A lease can start anywhere between samples. Keep the preceding offset
    // until a lease starting at the end of that gap would expire.
    fn update_min_offset(&mut self, value: i128, end: u64) -> i128 {
        let oldest = end.saturating_sub(self.lease_cap_ns);
        let offsets = &mut self.min_offsets;
        while offsets.front().is_some_and(|offset| offset.end < oldest) {
            offsets.pop_front();
        }
        // A newer, smaller offset outlives every larger one it replaces.
        while offsets.back().is_some_and(|offset| offset.value >= value) {
            offsets.pop_back();
        }
        offsets.push_back(Offset { value, end });
        offsets[0].value
    }

    fn on_read_error(&self) {
        PTP_READ_ERRORS.inc();
        // Keep an open window. After a fence, only a quorum round started
        // after this error can grant a new lease while PTP is unavailable.
        self.clock.set_open(true);
        fail::fail_point!("after_ptp_read_error");
    }

    fn run(&mut self, stop: Receiver<()>, sample_interval: Duration, path: &str) {
        let mut device = None;
        let mut last_read_at = Some(nanos(monotonic_raw_now()));
        let mut delayed = false;
        loop {
            let before = nanos(monotonic_raw_now());
            let delay = match read_ptp(path, &mut device) {
                Ok(ptp) => {
                    let after = nanos(monotonic_raw_now());
                    self.observe(before, ptp, after);
                    // Report gaps between reads, excluding the retry delay after an error.
                    let previous = last_read_at.replace(after);
                    let interval_ns = after - previous.unwrap_or(before);
                    let late = interval_ns >= self.threshold_ns;
                    if late && !delayed {
                        error!("PTP sampling delayed";
                            "path" => path,
                            "interval_ns" => interval_ns, "read_ns" => after - before,
                            "threshold_ns" => self.threshold_ns);
                    }
                    delayed = late;
                    if previous.is_none() {
                        info!("PTP device read succeeded after an error"; "path" => path);
                    }
                    sample_interval
                }
                Err(e) => {
                    self.on_read_error();
                    if last_read_at.take().is_some() {
                        delayed = false;
                        error!("failed to sample PTP clock"; "path" => path, "err" => %e);
                    }
                    device = None;
                    // Retry promptly once we have a baseline.
                    Duration::from_secs(if self.last_sample.is_some() { 1 } else { 10 })
                }
            };
            if stop.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                self.clock.set_open(false);
                return;
            }
        }
    }
}

fn read_ptp(path: &str, device: &mut Option<File>) -> io::Result<i128> {
    fail::fail_point!("mock_ptp_offset_ns", |arg| {
        fail::fail_point!("delay_mock_ptp_read");
        if arg.as_deref() == Some("stalled") {
            return Ok(0);
        }
        match arg.and_then(|s| s.parse::<i128>().ok()) {
            Some(offset) => Ok(i128::from(nanos(monotonic_raw_now())) + offset),
            None => Err(io::Error::other("injected PTP read error")),
        }
    });
    let fd = match device {
        Some(fd) => fd,
        None => device.insert(File::open(path)?),
    };
    device_time(fd)
}

#[cfg(target_os = "linux")]
fn device_time(device: &File) -> io::Result<i128> {
    use std::os::fd::AsFd;

    use rustix::time::{DynamicClockId, clock_gettime_dynamic};

    let ts = clock_gettime_dynamic(DynamicClockId::Dynamic(device.as_fd()))?;
    Ok(i128::from(ts.tv_sec) * 1_000_000_000 + i128::from(ts.tv_nsec))
}

#[cfg(not(target_os = "linux"))]
fn device_time(_: &File) -> io::Result<i128> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "PTP device clocks require Linux",
    ))
}

#[cfg(test)]
mod tests {
    use time::Duration as LeaseDuration;

    use super::*;
    use crate::store::util::{Lease, LeaseReadError, LeaseState};

    fn test_sampler() -> (Sampler, LeaseDuration) {
        // The first RAW timestamp on macOS can be zero, which means fenced.
        while nanos(monotonic_raw_now()) == 0 {
            std::thread::yield_now();
        }
        let mut cfg = Config::new();
        cfg.enable_ptp_lease_fence = true;
        (Sampler::new(&cfg), cfg.raft_store_max_leader_lease())
    }

    impl Sampler {
        fn observe_ms(&mut self, before: u64, ptp: i128, after: u64) {
            self.observe(before * 1_000_000, ptp * 1_000_000, after * 1_000_000);
        }
    }

    #[test]
    fn test_ptp_reopen_requires_fresh_quorum_for_each_region() {
        let (mut sampler, max_lease) = test_sampler();
        let clock = sampler.clock.clone();
        let [mut a, mut b] = std::array::from_fn(|_| Lease::new(max_lease, max_lease / 4));
        let renew = |lease: &mut Lease, ts| lease.renew_in_window(ts, Some(&clock));
        sampler.observe_ms(0, 0, 0);
        assert!(!renew(&mut a, monotonic_raw_now())); // Only a baseline.
        sampler.observe_ms(1, 1, 1);
        let old = monotonic_raw_now();
        assert!(renew(&mut a, old));
        assert!(renew(&mut b, old));
        let cached = a.maybe_new_remote_lease(1).unwrap();
        assert_eq!(cached.inspect(Some(old)), LeaseState::Valid);

        // Two 30 ms gains within a lease exceed the 50 ms budget together.
        sampler.observe_ms(2, 32, 2);
        assert_eq!(a.inspect(None), LeaseState::Valid);
        sampler.observe_ms(3, 63, 3);
        assert_eq!(a.inspect(None), LeaseState::Expired);
        assert!(!renew(&mut a, old));

        sampler.observe_ms(4, 64, 4);
        assert!(!renew(&mut a, old));
        assert_eq!(cached.inspect(Some(old)), LeaseState::Expired);
        let fresh = monotonic_raw_now();
        assert!(renew(&mut a, fresh));
        let new_handle = a.maybe_new_remote_lease(1).unwrap();
        assert_eq!(new_handle.inspect(Some(old)), LeaseState::Expired); // old snapshot
        assert_eq!(new_handle.inspect(Some(fresh)), LeaseState::Valid);
        // The old grant still identifies the fence after its expiry is cleared.
        let reason = cached.read_rejection(Some(fresh));
        assert!(matches!(reason, Some(LeaseReadError::PtpFenced)));
        assert_eq!(b.inspect(None), LeaseState::Expired);

        b.suspect(fresh + LeaseDuration::seconds(1));
        assert_eq!(b.inspect(None), LeaseState::Suspect);
        assert!(renew(&mut b, fresh));
        assert_eq!(b.inspect(None), LeaseState::Suspect); // leader transfer
    }

    #[test]
    fn test_ptp_pause_near_election_expires_only_old_lease() {
        let (mut sampler, max_lease) = test_sampler();
        // Both baseline reads take 40 ms before PTP records the time.
        sampler.observe_ms(0, 40, 40);
        sampler.observe_ms(60, 100, 100);
        let sent = monotonic_raw_now();
        let lease_at = |ts| {
            let mut lease = Lease::new(max_lease, max_lease / 4);
            assert!(lease.renew_in_window(ts, Some(&sampler.clock)));
            let remote = lease.maybe_new_remote_lease(1).unwrap();
            (lease, remote)
        };
        let (old, old_remote) = lease_at(sent);
        let (recent, recent_remote) = lease_at(sent + LeaseDuration::seconds(8));

        // PTP advances 9000 ms while RAW advances 8920 ms. The measured
        // gain is only 80 - 40 = 40 ms, so the old lease must expire on time.
        sampler.observe_ms(9020, 9100, 9020);
        let read = Some(sent + LeaseDuration::milliseconds(8920));
        assert_eq!(old.inspect(read), LeaseState::Expired);
        assert_eq!(old_remote.inspect(read), LeaseState::Expired);
        assert_eq!(recent.inspect(read), LeaseState::Valid);
        assert_eq!(recent_remote.inspect(read), LeaseState::Valid);
    }

    #[test]
    fn test_ptp_drift_and_offset_step() {
        let (mut sampler, _) = test_sampler();
        // The two 30 ms gains are 8901 ms apart, just beyond the lease cap.
        sampler.observe_ms(0, 0, 0);
        sampler.observe_ms(100, 130, 100);
        sampler.observe_ms(9001, 9061, 9001);
        let since = sampler.clock.grant_since().unwrap();
        // RAW gains 60 ms. Only the subsequent 50 ms PTP gain fences reads.
        sampler.observe_ms(9101, 9101, 9101);
        sampler.observe_ms(9102, 9151, 9102);
        assert_eq!(sampler.clock.grant_since(), Some(since));
        sampler.observe_ms(9103, 9153, 9103);
        assert!(sampler.clock.grant_since().is_none());
    }

    #[test]
    fn test_ptp_device_outage() {
        let (mut sampler, _) = test_sampler();
        sampler.on_read_error(); // Device missing at startup.
        let since = sampler.clock.grant_since().unwrap();
        sampler.observe_ms(0, 0, 50); // Too slow to establish a baseline.
        assert!(sampler.last_sample.is_none());
        sampler.observe_ms(51, 51, 51);
        sampler.observe_ms(52, 52, 52);
        assert_eq!(sampler.clock.grant_since(), Some(since));

        // A 25 ms gain across the outage still counts toward the next 25 ms.
        sampler.on_read_error();
        assert_eq!(sampler.clock.grant_since(), Some(since));
        sampler.observe_ms(20_000, 20_025, 20_000);
        assert_eq!(sampler.clock.grant_since(), Some(since));
        let old = monotonic_raw_now();
        sampler.observe_ms(20_001, 20_051, 20_001);
        assert!(sampler.clock.grant_since().is_none());
        sampler.on_read_error();
        assert!(sampler.clock.grant_since().unwrap() > since);
        assert!(sampler.clock.check_proposal_time(old).is_none());
    }

    #[test]
    fn test_ptp_read_delays_and_clock_progress() {
        let (mut sampler, _) = test_sampler();
        sampler.observe_ms(0, 0, 0);
        sampler.observe_ms(100, 100, 130); // 30 ms after capturing PTP.
        let since = sampler.clock.grant_since().unwrap();
        sampler.observe_ms(200, 0, 250); // Discard the slow read.
        sampler.observe_ms(8100, 8130, 8130); // 30 ms before capturing PTP.
        assert_eq!(sampler.clock.grant_since(), Some(since));

        sampler.observe_ms(8200, 8129, 8200); // Backward, even after a gap.
        assert!(sampler.clock.grant_since().is_none());
        sampler.observe_ms(8201, 8129, 8201); // Stalled.
        assert!(sampler.clock.grant_since().is_none());
        sampler.observe_ms(8202, 8130, 8202);
        assert!(sampler.clock.grant_since().is_some());
    }
}
