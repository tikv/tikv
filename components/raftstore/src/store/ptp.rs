// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Revoke Classic leader leases when the PTP clock gains time on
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

// The raw clock measures uptime and fits into u64 nanoseconds.
fn nanos(ts: Timespec) -> u64 {
    ts.sec as u64 * 1_000_000_000 + ts.nsec as u64
}

#[derive(Debug, Default)]
pub(super) struct PtpClock {
    // Zero fences all grants. Otherwise only quorum rounds sent after this RAW
    // timestamp can grant a lease.
    since: AtomicU64,
}

impl PtpClock {
    fn window(&self) -> Option<u64> {
        let since = self.since.load(Ordering::Acquire);
        (since != 0).then_some(since)
    }

    pub(super) fn grant_after(&self, sent: Timespec) -> Option<u64> {
        self.window().filter(|&since| nanos(sent) > since)
    }

    // Only the sampler writes the cutoff. Return whether admission changed.
    fn set_open(&self, open: bool) -> bool {
        if self.window().is_some() == open {
            return false;
        }
        let since = if open { nanos(monotonic_raw_now()) } else { 0 };
        self.since.store(since, Ordering::Release);
        if open {
            info!("PTP leader lease admission opened");
        }
        true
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
            let path = cfg.ptp_device_path.clone();
            let (stop, rx) = mpsc::channel();
            // Keep sampling off the shared background pool. A backlog there can
            // delay freeze detection while readers still use pre-freeze leases.
            let thread = thread::Builder::new()
                .name("ptp-lease-monitor".into())
                .spawn_wrapper(move || sampler.run(rx, interval, &path))?;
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
    // Increasing lower bounds on PTP - RAW over the lease window.
    min_offsets: VecDeque<(u64, i128)>,
    last_ptp: Option<i128>,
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
            history_ns: u64::try_from(cfg.ptp_lease_cap().as_nanos()).unwrap_or(u64::MAX),
            min_offsets: VecDeque::new(),
            last_ptp: None,
            startup: true,
        }
    }

    fn observe(&mut self, before: u64, ptp: i128, after: u64) {
        if after - before >= self.threshold_ns {
            return;
        }
        let oldest = after.saturating_sub(self.history_ns);
        let offsets = &mut self.min_offsets;
        // A quorum round can start between samples. Keep the preceding offset
        // until leases from the end of that gap expire.
        if let Some(last) = offsets.back_mut() {
            last.0 = after;
        }
        while offsets.front().is_some_and(|&(end, _)| end < oldest) {
            offsets.pop_front();
        }
        if let Some(previous) = self.last_ptp.replace(ptp) {
            // PTP was read between the RAW timestamps. Its current upper bound
            // and the lowest earlier bound give the largest possible gain.
            let gain = ptp - i128::from(before) - offsets[0].1;
            let stable = ptp > previous && gain < i128::from(self.threshold_ns);
            let changed = self.clock.set_open(stable);
            if !stable {
                offsets.clear();
                // The first comparison can detect an anomaly while still closed.
                if changed || self.startup {
                    log_clock_anomaly(ptp - previous, gain, self.threshold_ns);
                }
            }
            self.startup = false;
        }
        let low = ptp - i128::from(after);
        while offsets.back().is_some_and(|&(_, min)| min >= low) {
            offsets.pop_back();
        }
        offsets.push_back((after, low));
    }

    fn on_read_error(&self) {
        if self.startup {
            self.clock.set_open(true);
        }
        fail::fail_point!("after_ptp_read_error");
    }

    fn run(&mut self, stop: Receiver<()>, sample_interval: Duration, configured_path: &str) {
        let mut path = configured_path;
        let mut device = None;
        let mut last_read = Some(nanos(monotonic_raw_now()));
        let mut delayed = false;
        loop {
            let before = nanos(monotonic_raw_now());
            let delay = match read_ptp(&mut path, &mut device) {
                Ok(ptp) => {
                    let after = nanos(monotonic_raw_now());
                    self.observe(before, ptp, after);
                    let previous = last_read.replace(after);
                    // Exclude the retry backoff after an I/O error.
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
                        info!("resumed sampling PTP clock"; "path" => path);
                    }
                    sample_interval
                }
                Err(e) => {
                    self.on_read_error();
                    if last_read.take().is_some() {
                        delayed = false;
                        error!("failed to sample PTP clock"; "path" => path, "err" => %e);
                    }
                    device = None;
                    if self.last_ptp.is_none() {
                        path = configured_path;
                        Duration::from_secs(10)
                    } else {
                        // Retry the same clock promptly once we have a baseline.
                        Duration::from_secs(1)
                    }
                }
            };
            if stop.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                self.clock.set_open(false);
                return;
            }
        }
    }
}

fn log_clock_anomaly(delta: i128, gain: i128, threshold_ns: u64) {
    let reason = match delta {
        0 => "clock_stalled",
        ..0 => "clock_backward",
        _ => "offset_exceeded",
    };
    warn!("PTP clock anomaly detected, fencing leader leases";
        "reason" => reason,
        "ptp_delta_ms" => delta as f64 / 1_000_000.0,
        "offset_gain_ms" => gain as f64 / 1_000_000.0,
        "threshold_ms" => threshold_ns as f64 / 1_000_000.0);
}

fn open_ptp(path: &mut &str, open: impl Fn(&str) -> io::Result<File>) -> io::Result<File> {
    if path.is_empty() {
        *path = "/dev/ptp";
        match open(path) {
            Err(e) if e.kind() == io::ErrorKind::NotFound => *path = "/dev/ptp_hyperv",
            result => return result,
        }
    }
    open(path)
}

fn read_ptp(path: &mut &str, device: &mut Option<File>) -> io::Result<i128> {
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
        None => device.insert(open_ptp(path, |p| File::open(p))?),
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
    fn test_ptp_device_selection() {
        let mut path = "";
        open_ptp(&mut path, |_| tempfile::tempfile()).unwrap();
        assert_eq!(path, "/dev/ptp");

        let missing = |_: &str| Err(io::ErrorKind::NotFound.into());
        open_ptp(&mut path, missing).unwrap_err();
        assert_eq!(path, "/dev/ptp");

        path = "";
        open_ptp(&mut path, |p| match p {
            "/dev/ptp" => missing(p),
            "/dev/ptp_hyperv" => tempfile::tempfile(),
            _ => unreachable!(),
        })
        .unwrap();
        assert_eq!(path, "/dev/ptp_hyperv");

        path = "";
        open_ptp(&mut path, |_| Err(io::ErrorKind::PermissionDenied.into())).unwrap_err();
        assert_eq!(path, "/dev/ptp");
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

        let recent_sent = sent + LeaseDuration::seconds(8);
        let raw = nanos(recent_sent);
        sampler.observe(raw, i128::from(raw), raw);
        assert!(recent.renew_in_window(recent_sent, Some(&clock)));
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
        let mut raw = nanos(monotonic_raw_now());
        sampler.observe(raw, i128::from(raw), raw);
        // Gain 20 ms per lease window, reaching 60 ms across three windows.
        for gain_ms in [20, 40, 60] {
            raw += sampler.history_ns;
            sampler.observe(raw, i128::from(raw) + gain_ms * 1_000_000, raw);
            assert!(sampler.clock.window().is_some());
        }
        // RAW advances 100 ms and PTP advances 40 ms. Keep the same lease window.
        let window = sampler.clock.window();
        raw += 100_000_000;
        sampler.observe(raw, i128::from(raw), raw);
        assert_eq!(sampler.clock.window(), window);
        // A subsequent gain of exactly 50 ms from that new low fences the lease.
        raw += 1_000_000;
        sampler.observe(raw, i128::from(raw) + 50_000_000, raw);
        assert!(sampler.clock.window().is_none());
    }

    #[test]
    fn test_ptp_device_outage_preserves_grants_until_observed_clock_step() {
        let mut sampler = Sampler::new(&Config::default());
        let clock = sampler.clock.clone();
        sampler.on_read_error(); // Device missing at startup.
        let sent = monotonic_raw_now();
        let since = clock.grant_after(sent).unwrap();
        // The first successful read is too slow to establish a baseline.
        let raw = nanos(sent) + sampler.threshold_ns;
        sampler.observe(nanos(sent), 0, raw);
        assert_eq!(clock.grant_after(sent), Some(since));
        sampler.observe(raw, i128::from(raw), raw);
        assert_eq!(clock.grant_after(sent), Some(since));

        // Both clocks advanced equally during an outage longer than the
        // offset history. Ordinary Raft renewals remain in the same window.
        sampler.on_read_error();
        let later = raw + sampler.history_ns * 2;
        sampler.observe(later, i128::from(later), later);
        assert_eq!(clock.grant_after(sent), Some(since));

        // Two offset changes add up to the threshold across recovery.
        sampler.on_read_error();
        let later = later + sampler.history_ns * 2;
        sampler.observe(later, i128::from(later + sampler.threshold_ns / 2), later);
        assert_eq!(clock.grant_after(sent), Some(since));
        // Keep the pre-gap offset for quorum rounds sent during the gap.
        let later = later + 1;
        sampler.observe(later, i128::from(later + sampler.threshold_ns), later);
        assert!(clock.window().is_none());
        sampler.on_read_error();
        assert!(clock.window().is_none());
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
        assert_eq!(lease.inspect(None), LeaseState::Valid);
        assert_eq!(remote.inspect(None), LeaseState::Valid);
        // Ignore the imprecise PTP value even though it appears to go backwards.
        let raw = nanos(monotonic_raw_now());
        sampler.observe(nanos(sent), 0, raw);
        assert_eq!(remote.inspect(None), LeaseState::Valid);
        sampler.observe(raw + 1, i128::from(raw + 1), raw + 1);
        assert_eq!(lease.inspect(None), LeaseState::Valid);
        assert_eq!(remote.inspect(None), LeaseState::Valid);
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
