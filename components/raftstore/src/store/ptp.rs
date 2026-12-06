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
        mpsc::{self, Receiver, Sender},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

use tikv_util::{
    info,
    sys::thread::StdThreadBuildWrapper,
    time::{Timespec, monotonic_raw_now},
    warn,
};

const DEVICE: &str = "/dev/ptp_hyperv";
const SAMPLE_INTERVAL: Duration = Duration::from_millis(1);
const RETRY_INTERVAL: Duration = Duration::from_secs(1);
pub(super) const PTP_LEASE_MARGIN: Duration = Duration::from_millis(50);
const MAX_SAMPLE_AGE_NS: u64 = 50_000_000;
const CLOSED: u64 = u64::MAX;

// The raw clock measures uptime and fits into u64 nanoseconds.
fn nanos(ts: Timespec) -> u64 {
    ts.sec as u64 * 1_000_000_000 + ts.nsec as u64
}

#[derive(Debug)]
pub(super) struct PtpClock {
    // RAW timestamp of the most recent reopening. Only the sampler writes it.
    since: AtomicU64,
    sampled_at: AtomicU64,
}

impl PtpClock {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            since: AtomicU64::new(CLOSED),
            sampled_at: AtomicU64::new(0),
        })
    }

    fn window(&self) -> u64 {
        // Read the heartbeat first. A heartbeat published after a gap must
        // never make a grant from before that gap look current again.
        let sampled_at = self.sampled_at.load(Ordering::Acquire);
        if nanos(monotonic_raw_now()).saturating_sub(sampled_at) >= MAX_SAMPLE_AGE_NS {
            return CLOSED;
        }
        self.since.load(Ordering::Acquire)
    }

    pub(super) fn grant_after(&self, sent: Timespec) -> Option<u64> {
        let since = self.window();
        (nanos(sent) > since).then_some(since)
    }

    pub(super) fn start(lease_cap: Duration) -> io::Result<(Arc<Self>, PtpMonitor)> {
        let clock = Self::new();
        if lease_cap.is_zero() {
            warn!("using quorum reads because the PTP margin leaves no time for a local lease");
            return Ok((clock, PtpMonitor(None)));
        }
        let mut sampler = Sampler::new(clock.clone(), lease_cap);
        let (tx, rx) = mpsc::channel();
        let thread = thread::Builder::new()
            .name("ptp-lease-monitor".into())
            .spawn_wrapper(move || sampler.run(rx))?;
        Ok((clock, PtpMonitor(Some((tx, thread)))))
    }
}

#[derive(Clone, Debug)]
pub(super) struct PtpGrant {
    pub(super) clock: Arc<PtpClock>,
    pub(super) since: u64,
}

impl PtpGrant {
    pub(super) fn is_current(&self) -> bool {
        self.since == self.clock.window()
    }

    pub(super) fn covers(&self, ts: Timespec) -> bool {
        nanos(ts) > self.since && self.is_current()
    }
}

pub(super) struct PtpMonitor(Option<(Sender<()>, JoinHandle<()>)>);

impl Drop for PtpMonitor {
    fn drop(&mut self) {
        if let Some((stop, thread)) = self.0.take() {
            drop(stop);
            let _ = thread.join();
        }
    }
}

struct Sampler {
    clock: Arc<PtpClock>,
    history_ns: u64,
    // Monotone queues. Their fronts bound every retained sample's PTP - RAW offset.
    min_offsets: VecDeque<(u64, i128)>,
    max_offsets: VecDeque<(u64, i128)>,
    last: Option<(u64, i128)>,
}

impl Sampler {
    fn new(clock: Arc<PtpClock>, lease_cap: Duration) -> Self {
        // Include the last sample before the oldest still-eligible send. The election
        // cap also covers peers created after an online increase of the configured
        // lease.
        let history_ns = u64::try_from(lease_cap.as_nanos())
            .unwrap_or(u64::MAX)
            .saturating_add(MAX_SAMPLE_AGE_NS);
        Self {
            clock,
            history_ns,
            min_offsets: VecDeque::new(),
            max_offsets: VecDeque::new(),
            last: None,
        }
    }

    fn close(&mut self) {
        self.clock.since.store(CLOSED, Ordering::Release);
        self.min_offsets.clear();
        self.max_offsets.clear();
        self.last = None;
    }

    fn observe(&mut self, before: u64, ptp: i128, after: u64) {
        let span = after - before;
        let margin = PTP_LEASE_MARGIN.as_nanos() as i128;
        if i128::from(span) >= margin {
            self.close();
            return;
        }
        let oldest = after.saturating_sub(self.history_ns);
        for offsets in [&mut self.min_offsets, &mut self.max_offsets] {
            while offsets.front().is_some_and(|&(at, _)| at < oldest) {
                offsets.pop_front();
            }
        }
        // clock_gettime sampled PTP somewhere inside [before, after]. Compare the
        // widest possible difference, including uncertainty at both endpoints.
        let low = ptp - i128::from(after);
        let high = ptp - i128::from(before);
        let stable = self
            .last
            .is_some_and(|(last, last_ptp)| after - last < MAX_SAMPLE_AGE_NS && ptp > last_ptp)
            && self
                .min_offsets
                .front()
                .is_some_and(|&(_, min)| high - min < margin)
            && self
                .max_offsets
                .front()
                .is_some_and(|&(_, max)| max - low < margin);
        if !stable {
            self.close();
        } else if self.clock.since.load(Ordering::Relaxed) == CLOSED {
            // Take the cutoff at publication. A completion delayed between
            // taking the second sample and reopening still needs a new round.
            self.clock
                .since
                .store(nanos(monotonic_raw_now()), Ordering::Release);
        }
        while self.min_offsets.back().is_some_and(|&(_, min)| min >= low) {
            self.min_offsets.pop_back();
        }
        self.min_offsets.push_back((after, low));
        while self.max_offsets.back().is_some_and(|&(_, max)| max <= high) {
            self.max_offsets.pop_back();
        }
        self.max_offsets.push_back((after, high));
        self.last = Some((after, ptp));
        self.clock.sampled_at.store(after, Ordering::Release);
    }

    fn run(&mut self, stop: Receiver<()>) {
        let mut device = None;
        let mut reported_error = false;
        loop {
            let was_open = self.clock.since.load(Ordering::Relaxed) != CLOSED;
            let before = nanos(monotonic_raw_now());
            let delay = match read_ptp(&mut device) {
                Ok(ptp) => {
                    self.observe(before, ptp, nanos(monotonic_raw_now()));
                    reported_error = false;
                    SAMPLE_INTERVAL
                }
                Err(e) => {
                    self.close();
                    if !reported_error {
                        warn!("failed to sample Hyper-V PTP clock"; "path" => DEVICE, "err" => %e);
                        reported_error = true;
                    }
                    device = None;
                    RETRY_INTERVAL
                }
            };
            let is_open = self.clock.since.load(Ordering::Relaxed) != CLOSED;
            if is_open != was_open {
                info!("PTP leader lease admission changed"; "open" => is_open);
            }
            if stop.recv_timeout(delay) != Err(mpsc::RecvTimeoutError::Timeout) {
                self.close();
                return;
            }
        }
    }
}

fn read_ptp(device: &mut Option<File>) -> io::Result<i128> {
    fail::fail_point!(
        "mock_ptp_offset_ns",
        |arg| match arg.and_then(|s| s.parse::<i128>().ok()) {
            Some(offset) => Ok(i128::from(nanos(monotonic_raw_now())) + offset),
            None => Err(io::Error::other("injected PTP read error")),
        }
    );
    let fd = match device {
        Some(fd) => fd,
        None => device.insert(File::open(DEVICE)?),
    };
    device_time(fd)
}

#[cfg(target_os = "linux")]
fn device_time(device: &File) -> io::Result<i128> {
    use std::os::fd::AsRawFd;
    // Linux FD_TO_CLOCKID. The borrowed file keeps the dynamic clock ID alive.
    let clock_id = ((!device.as_raw_fd()) << 3) | 3;
    let mut ts = libc::timespec {
        tv_sec: 0,
        tv_nsec: 0,
    };
    // SAFETY: ts points to writable storage for the duration of the call.
    if unsafe { libc::clock_gettime(clock_id, &mut ts) } != 0 {
        return Err(io::Error::last_os_error());
    }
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
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone(), Duration::from_secs(9));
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
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone(), cfg.ptp_lease_cap());
        let mut lease = Lease::new(
            cfg.raft_store_max_leader_lease(),
            cfg.renew_leader_lease_advance_duration(),
        );
        let mut recent = Lease::new(
            cfg.raft_store_max_leader_lease(),
            cfg.renew_leader_lease_advance_duration(),
        );
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        let sent = monotonic_raw_now();
        assert!(lease.renew_in_window(sent, Some(&clock)));
        let remote = lease.maybe_new_remote_lease(1).unwrap();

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
        assert_eq!(lease.inspect(Some(read)), LeaseState::Expired);
        assert_eq!(remote.inspect(Some(read)), LeaseState::Expired);
        assert_eq!(recent.inspect(Some(read)), LeaseState::Valid);
        assert_eq!(recent_remote.inspect(Some(read)), LeaseState::Valid);
    }

    #[test]
    fn test_ptp_drift_and_offset_step() {
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone(), Duration::from_secs(9));
        let start = nanos(monotonic_raw_now());
        // Each 20 ms of RAW adds 1 us of negative offset (-50 ppm). The
        // accumulated drift exceeds 50 ms over the run, but stays below 1 ms
        // in any lease.
        for i in 0..=60_000 {
            let raw = start + i * 20_000_000;
            sampler.observe(raw, i128::from(raw) - i128::from(i * 1000), raw);
            if i > 0 {
                assert_ne!(clock.since.load(Ordering::Acquire), CLOSED);
            }
        }
        let raw = start + 60_001 * 20_000_000;
        // From -60 ms to +20 ms in one sample.
        sampler.observe(raw, i128::from(raw) + 20_000_000, raw);
        assert_eq!(clock.since.load(Ordering::Acquire), CLOSED);
    }

    #[test]
    fn test_ptp_offset_measurement_uncertainty() {
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone(), Duration::from_secs(9));
        let start = nanos(monotonic_raw_now());
        let ms = 1_000_000;
        sampler.observe(start, i128::from(start), start);
        sampler.observe(start + ms, i128::from(start + 11 * ms), start + 21 * ms);
        assert_ne!(clock.window(), CLOSED);
        // Midpoints differ by 35 ms. Each sample has 10 ms of uncertainty,
        // so the two actual offsets could be 55 ms apart.
        sampler.observe(
            start + 25 * ms,
            i128::from(start + 70 * ms),
            start + 45 * ms,
        );
        assert_eq!(clock.window(), CLOSED);
    }

    #[test]
    fn test_ptp_sampling_gap_and_backward_step() {
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone(), Duration::from_secs(9));
        let raw = nanos(monotonic_raw_now());
        sampler.observe(raw, 10, raw);
        sampler.observe(raw + 1, 11, raw + 1);
        assert_ne!(clock.window(), CLOSED);
        sampler.observe(raw + 2, 10, raw + 2);
        assert_eq!(clock.window(), CLOSED);
        sampler.observe(raw + 3, 10, raw + 3);
        assert_eq!(clock.window(), CLOSED);
        sampler.observe(raw + 4, 11, raw + 4);
        assert_ne!(clock.window(), CLOSED);
        let late = raw + 4 + MAX_SAMPLE_AGE_NS;
        sampler.observe(late, i128::from(MAX_SAMPLE_AGE_NS) + 11, late);
        assert_eq!(clock.window(), CLOSED);
        sampler.observe(late, 12, late + MAX_SAMPLE_AGE_NS);
        assert!(sampler.last.is_none());

        // The read side must also close when the monitor stops running.
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        assert_ne!(clock.window(), CLOSED);
        thread::sleep(Duration::from_nanos(MAX_SAMPLE_AGE_NS));
        assert_eq!(clock.window(), CLOSED);
    }
}
