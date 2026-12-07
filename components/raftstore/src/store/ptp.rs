// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Revoke Classic leader leases when the elapsed time on the Azure Hyper-V
//! clock diverges from the guest's monotonic raw clock.

use std::{
    collections::VecDeque,
    fs::File,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, Ordering},
        mpsc::{self, Receiver},
    },
    thread,
    time::Duration,
};

use tikv_util::{
    DeferContext, error, info,
    sys::thread::StdThreadBuildWrapper,
    time::{Timespec, monotonic_raw_now},
    warn,
};

use super::Config;

const DEVICE: &str = "/dev/ptp_hyperv";
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
const DEVICE_UNAVAILABLE: u64 = u64::MAX;

// The raw clock measures uptime and fits into u64 nanoseconds.
fn nanos(ts: Timespec) -> u64 {
    ts.sec as u64 * 1_000_000_000 + ts.nsec as u64
}

#[derive(Debug, Default)]
pub(super) struct PtpClock {
    // A grant belongs to the window in which its quorum round started.
    since: AtomicU64,
    // RAW deadline. Zero fences reads; a device error suspends the heartbeat.
    deadline: AtomicU64,
}

impl PtpClock {
    fn window(&self) -> Option<u64> {
        let deadline = self.deadline.load(Ordering::Acquire);
        let now = nanos(monotonic_raw_now());
        let since = self.since.load(Ordering::Acquire);
        (since <= now && now < deadline).then_some(since)
    }

    pub(super) fn grant_after(&self, sent: Timespec) -> Option<u64> {
        self.window().filter(|&since| nanos(sent) > since)
    }

    // Only the sampler publishes. Install the new quorum cutoff before reopening.
    fn publish(&self, deadline: u64) {
        let previous = self.deadline.load(Ordering::Relaxed);
        if deadline == 0 {
            // Also fence readers that already loaded the previous deadline.
            self.since.store(u64::MAX, Ordering::Release);
        } else if previous == 0 || (deadline == DEVICE_UNAVAILABLE && self.window().is_none()) {
            // A good sample can refresh a stale window. An I/O error alone
            // cannot revalidate it, so start with a fresh quorum cutoff.
            self.since
                .store(nanos(monotonic_raw_now()), Ordering::Release);
        }
        self.deadline.store(deadline, Ordering::Release);
        if (previous == 0) != (deadline == 0) {
            info!("PTP leader lease admission changed"; "open" => deadline != 0);
        }
    }

    pub(super) fn start(
        cfg: &Config,
        on_stop: &mut Vec<Box<dyn FnOnce() + Send>>,
    ) -> io::Result<Option<Arc<Self>>> {
        if !cfg.enable_ptp_lease_fence {
            return Ok(None);
        }
        let mut sampler = Sampler::new(cfg);
        let clock = sampler.clock.clone();
        if cfg.ptp_lease_cap().is_zero() {
            warn!("using quorum reads because the PTP margin leaves no time for a local lease");
        } else {
            let interval = cfg.ptp_sample_interval.0;
            let (stop, rx) = mpsc::channel();
            let thread = thread::Builder::new()
                .name("ptp-lease-monitor".into())
                .spawn_wrapper(move || sampler.run(rx, interval))?;
            let guard = DeferContext::new(move || {
                drop(stop);
                let _ = thread.join();
            });
            on_stop.push(Box::new(move || drop(guard)));
        }
        Ok(Some(clock))
    }
}

#[derive(Clone, Debug)]
pub(super) struct PtpGrant {
    pub(super) clock: Arc<PtpClock>,
    pub(super) since: u64,
}

impl PtpGrant {
    pub(super) fn is_current(&self) -> bool {
        self.clock.window() == Some(self.since)
    }

    pub(super) fn covers(&self, ts: Timespec) -> bool {
        nanos(ts) > self.since && self.is_current()
    }
}

struct Sampler {
    clock: Arc<PtpClock>,
    threshold_ns: u64,
    history_ns: u64,
    // Monotone queues. Their fronts bound every retained sample's PTP - RAW offset.
    min_offsets: VecDeque<(u64, i128)>,
    max_offsets: VecDeque<(u64, i128)>,
    last_ptp: Option<i128>,
}

impl Sampler {
    fn new(cfg: &Config) -> Self {
        // Use the election cap to also cover peers created after an online
        // increase of the configured lease.
        let threshold = cfg.ptp_lease_fence_threshold.0;
        Self {
            clock: Arc::default(),
            threshold_ns: u64::try_from(threshold.as_nanos()).unwrap_or(u64::MAX),
            history_ns: u64::try_from(cfg.ptp_lease_cap().as_nanos()).unwrap_or(u64::MAX),
            min_offsets: VecDeque::new(),
            max_offsets: VecDeque::new(),
            last_ptp: None,
        }
    }

    fn close(&mut self) {
        self.clock.publish(0);
        self.min_offsets.clear();
        self.max_offsets.clear();
        self.last_ptp = None;
    }

    fn observe(&mut self, before: u64, ptp: i128, after: u64) {
        let span = after - before;
        let margin = i128::from(self.threshold_ns);
        if i128::from(span) >= margin {
            // Discard the imprecise reading. Even after an I/O outage, readers
            // must now wait for a precise sample; keep the last good baseline.
            self.clock.deadline.fetch_min(after, Ordering::Release);
            return;
        }
        let oldest = after.saturating_sub(self.history_ns);
        for offsets in [&mut self.min_offsets, &mut self.max_offsets] {
            // A quorum round can start anywhere between two samples. Retain
            // the preceding offset until leases from that interval expire.
            if let Some(last) = offsets.back_mut() {
                last.0 = after;
            }
            while offsets.front().is_some_and(|&(end, _)| end < oldest) {
                offsets.pop_front();
            }
        }
        // clock_gettime sampled PTP somewhere inside [before, after]. Compare the
        // widest possible difference, including uncertainty at both endpoints.
        let low = ptp - i128::from(after);
        let high = ptp - i128::from(before);
        let stable = match self.last_ptp {
            Some(last_ptp) => {
                ptp > last_ptp
                    && high - self.min_offsets[0].1 < margin
                    && self.max_offsets[0].1 - low < margin
            }
            // An I/O error at startup may already have admitted Raft leases.
            None => self.clock.deadline.load(Ordering::Relaxed) != 0,
        };
        if stable {
            self.clock.publish(after.saturating_add(self.threshold_ns));
        } else {
            self.close();
        }
        while self.min_offsets.back().is_some_and(|&(_, min)| min >= low) {
            self.min_offsets.pop_back();
        }
        self.min_offsets.push_back((after, low));
        while self.max_offsets.back().is_some_and(|&(_, max)| max <= high) {
            self.max_offsets.pop_back();
        }
        self.max_offsets.push_back((after, high));
        self.last_ptp = Some(ptp);
    }

    fn run(&mut self, stop: Receiver<()>, sample_interval: Duration) {
        let mut device = None;
        loop {
            let unavailable = self.clock.deadline.load(Ordering::Relaxed) == DEVICE_UNAVAILABLE;
            let before = nanos(monotonic_raw_now());
            let delay = match read_ptp(&mut device) {
                Ok(ptp) => {
                    self.observe(before, ptp, nanos(monotonic_raw_now()));
                    if unavailable {
                        info!("resumed sampling Hyper-V PTP clock"; "path" => DEVICE);
                    }
                    sample_interval
                }
                Err(e) => {
                    if !unavailable {
                        self.clock.publish(DEVICE_UNAVAILABLE);
                        error!("failed to sample Hyper-V PTP clock";
                            "path" => DEVICE, "err" => %e);
                    }
                    device = None;
                    RETRY_INTERVAL
                }
            };
            if stop.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                self.close();
                return;
            }
        }
    }
}

fn read_ptp(device: &mut Option<File>) -> io::Result<i128> {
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
        None => device.insert(File::open(DEVICE)?),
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
    use crate::store::util::{Lease, LeaseState};

    // Supply paired clock samples without waiting for a real VM or a scheduler
    // tick.
    fn sample(sampler: &mut Sampler, offset: i128) {
        let raw = nanos(monotonic_raw_now());
        sampler.observe(raw, i128::from(raw) + offset, raw);
    }

    #[test]
    fn test_ptp_reopen_requires_fresh_quorum_for_each_region() {
        let mut sampler = Sampler::new(&Config::default());
        let clock = sampler.clock.clone();
        let lease = || Lease::new(LeaseDuration::seconds(9), LeaseDuration::seconds(1));
        let mut a = lease();
        let mut b = lease();
        let renew = |lease: &mut Lease, ts| lease.renew_in_window(ts, Some(&clock));
        assert!(!renew(&mut a, monotonic_raw_now()));
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        let old = monotonic_raw_now();
        assert!(renew(&mut a, old));
        assert!(renew(&mut b, old));
        let cached = a.maybe_new_remote_lease(1).unwrap();
        assert_eq!(cached.inspect(Some(old)), LeaseState::Valid);

        // Two increments, each below the threshold, exhaust the lease margin
        // cumulatively.
        sample(&mut sampler, 30_000_000);
        sample(&mut sampler, 60_000_000);
        assert!(!renew(&mut a, old));
        assert_eq!(a.inspect(None), LeaseState::Suspect);
        sample(&mut sampler, 60_000_000);
        assert!(!renew(&mut a, old));
        assert_eq!(cached.inspect(Some(old)), LeaseState::Expired);
        let fresh = monotonic_raw_now();
        assert!(renew(&mut a, fresh));
        let new_handle = a.maybe_new_remote_lease(1).unwrap();
        assert!(!a.ptp_grant().unwrap().covers(old)); // old pending ReadIndex
        assert_eq!(new_handle.inspect(Some(old)), LeaseState::Expired); // old snapshot
        assert_eq!(new_handle.inspect(Some(fresh)), LeaseState::Valid);
        assert_eq!(cached.inspect(Some(fresh)), LeaseState::Expired);
        assert_eq!(b.inspect(None), LeaseState::Suspect);

        b.suspect(fresh + LeaseDuration::seconds(1));
        assert!(renew(&mut b, fresh));
        assert_eq!(b.inspect(None), LeaseState::Suspect); // leader transfer
    }

    #[test]
    fn test_ptp_pause_near_election_expires_only_old_lease() {
        let cfg = crate::store::Config {
            enable_ptp_lease_fence: true,
            ..Default::default()
        };
        let mut sampler = Sampler::new(&cfg);
        let clock = sampler.clock.clone();
        let lease = || {
            Lease::new(
                cfg.raft_store_max_leader_lease(),
                cfg.renew_leader_lease_advance_duration(),
            )
        };
        let (mut old, mut recent) = (lease(), lease());
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        let sent = monotonic_raw_now();
        assert!(old.renew_in_window(sent, Some(&clock)));
        let remote = old.maybe_new_remote_lease(1).unwrap();

        let start = nanos(sent);
        for ms in (0..=8980).step_by(20) {
            let t = start + ms * 1_000_000;
            sampler.observe(t, i128::from(t), t);
            if ms == 8000 {
                assert!(recent.renew_in_window(sent + LeaseDuration::seconds(8), Some(&clock)));
            }
        }
        let recent_remote = recent.maybe_new_remote_lease(1).unwrap();
        // At 9030 ms the new leader can already have committed. The guest RAW
        // clock lost 40 ms, within the store-wide 50 ms allowance.
        let read = sent + LeaseDuration::milliseconds(8990);
        let raw = nanos(read);
        sampler.observe(raw, i128::from(raw) + 40_000_000, raw);
        assert_eq!(old.inspect(Some(read)), LeaseState::Expired);
        assert_eq!(remote.inspect(Some(read)), LeaseState::Expired);
        assert_eq!(recent.inspect(Some(read)), LeaseState::Valid);
        assert_eq!(recent_remote.inspect(Some(read)), LeaseState::Valid);
    }

    #[test]
    fn test_ptp_drift_and_offset_step() {
        let mut sampler = Sampler::new(&Config::default());
        let start = nanos(monotonic_raw_now());
        // Each 20 ms of RAW adds 1 us of negative offset (-50 ppm). The
        // accumulated drift exceeds 50 ms over the run, but stays below 1 ms
        // in any lease.
        for i in 0..=60_000 {
            let raw = start + i * 20_000_000;
            sampler.observe(raw, i128::from(raw) - i128::from(i * 1000), raw);
            if i > 0 {
                assert!(sampler.clock.window().is_some());
            }
        }
        let raw = start + 60_001 * 20_000_000;
        // From -60 ms to +20 ms in one sample.
        sampler.observe(raw, i128::from(raw) + 20_000_000, raw);
        assert!(sampler.clock.window().is_none());
    }

    #[test]
    fn test_ptp_device_outage_preserves_grants_until_observed_clock_step() {
        let mut sampler = Sampler::new(&Config::default());
        let clock = sampler.clock.clone();
        clock.publish(DEVICE_UNAVAILABLE); // Device missing at startup.
        let sent = monotonic_raw_now();
        let since = clock.grant_after(sent).unwrap();
        // The first successful read is too slow to establish a baseline.
        let raw = nanos(sent) + sampler.threshold_ns;
        sampler.observe(nanos(sent), 0, raw);
        assert_eq!(clock.deadline.load(Ordering::Relaxed), raw);
        sampler.observe(raw, i128::from(raw), raw);
        assert_eq!(clock.grant_after(sent), Some(since));

        // Both clocks advanced equally during an outage longer than the
        // offset history. Ordinary Raft renewals remain in the same window.
        clock.publish(DEVICE_UNAVAILABLE);
        let later = raw + sampler.history_ns * 2;
        sampler.observe(later, i128::from(later), later);
        assert_eq!(clock.grant_after(sent), Some(since));

        // Two offset changes add up to the threshold across recovery.
        clock.publish(DEVICE_UNAVAILABLE);
        let later = later + sampler.history_ns * 2;
        sampler.observe(later, i128::from(later + sampler.threshold_ns / 2), later);
        assert_eq!(clock.grant_after(sent), Some(since));
        // Keep the pre-gap offset for quorum rounds sent during the gap.
        let later = later + 1;
        sampler.observe(later, i128::from(later + sampler.threshold_ns), later);
        assert!(clock.window().is_none());
        // An I/O error must not revive a quorum round sent before the jump.
        clock.publish(DEVICE_UNAVAILABLE);
        assert_eq!(clock.grant_after(sent), None);
        assert_ne!(clock.grant_after(monotonic_raw_now()).unwrap(), since);
    }

    #[test]
    fn test_ptp_offset_measurement_uncertainty() {
        let mut sampler = Sampler::new(&Config::default());
        let start = nanos(monotonic_raw_now());
        let ms = 1_000_000;
        sampler.observe(start, i128::from(start), start);
        sampler.observe(start + ms, i128::from(start + 11 * ms), start + 21 * ms);
        assert!(sampler.clock.window().is_some());
        // Midpoints differ by 35 ms. Each sample has 10 ms of uncertainty,
        // so the two actual offsets could be 55 ms apart.
        sampler.observe(
            start + 25 * ms,
            i128::from(start + 70 * ms),
            start + 45 * ms,
        );
        assert!(sampler.clock.window().is_none());
    }

    #[test]
    fn test_ptp_sampling_gap_and_backward_step() {
        let threshold = Duration::from_millis(20);
        let cfg = Config {
            ptp_lease_fence_threshold: tikv_util::config::ReadableDuration(threshold),
            ..Default::default()
        };
        let mut sampler = Sampler::new(&cfg);
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        let sent = monotonic_raw_now();
        let mut lease = Lease::new(LeaseDuration::seconds(1), LeaseDuration::default());
        assert!(lease.renew_in_window(sent, Some(&sampler.clock)));
        let remote = lease.maybe_new_remote_lease(1).unwrap();

        thread::sleep(threshold);
        assert_eq!(lease.inspect(None), LeaseState::Suspect);
        assert_eq!(remote.inspect(None), LeaseState::Expired);
        // A read spanning the gap cannot establish a precise offset.
        let raw = nanos(monotonic_raw_now());
        sampler.observe(nanos(sent), 0, raw);
        assert!(sampler.clock.window().is_none());
        sampler.observe(raw + 1, i128::from(raw + 1), raw + 1);
        assert_eq!(lease.inspect(None), LeaseState::Valid);
        assert_eq!(remote.inspect(None), LeaseState::Valid);
        assert_eq!(
            remote.inspect(Some(sent + LeaseDuration::seconds(1))),
            LeaseState::Expired
        );

        // A precise reading that goes backwards across a gap fences the grant.
        let late = raw + 1 + sampler.threshold_ns;
        sampler.observe(late, i128::from(raw), late);
        assert!(sampler.clock.window().is_none());
        sampler.observe(late + 1, i128::from(raw), late + 1);
        assert!(sampler.clock.window().is_none()); // clock still stalled
        sampler.observe(late + 2, i128::from(raw + 1), late + 2);
        assert!(sampler.clock.window().is_some());
        assert_eq!(remote.inspect(None), LeaseState::Expired);
    }
}
