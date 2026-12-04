// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Revoke Classic leader leases when the elapsed time on the Azure Hyper-V
//! clock diverges from the guest's monotonic raw clock.

use std::{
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
const MAX_OFFSET_CHANGE_NS: i128 = 50_000_000;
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

    pub(super) fn start() -> io::Result<(Arc<Self>, PtpMonitor)> {
        let clock = Self::new();
        let mut sampler = Sampler::new(clock.clone());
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
    anchor: Option<i128>,
    last: Option<(u64, i128)>,
}

impl Sampler {
    fn new(clock: Arc<PtpClock>) -> Self {
        Self {
            clock,
            anchor: None,
            last: None,
        }
    }

    fn close(&mut self) {
        self.clock.since.store(CLOSED, Ordering::Release);
        self.anchor = None;
        self.last = None;
    }

    fn observe(&mut self, before: u64, ptp: i128, after: u64) {
        let span = after - before;
        if span >= MAX_SAMPLE_AGE_NS {
            self.close();
            return;
        }
        let midpoint = before + span / 2;
        let offset = ptp - i128::from(midpoint);
        let stable = self
            .anchor
            .is_some_and(|a| (offset - a).abs() < MAX_OFFSET_CHANGE_NS)
            && self
                .last
                .is_some_and(|(last, last_ptp)| after - last < MAX_SAMPLE_AGE_NS && ptp > last_ptp);
        if !stable {
            self.close();
            self.anchor = Some(offset);
        } else if self.clock.since.load(Ordering::Relaxed) == CLOSED {
            // Take the cutoff at publication. A completion delayed between
            // taking the second sample and reopening still needs a new round.
            self.clock
                .since
                .store(nanos(monotonic_raw_now()), Ordering::Release);
        }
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
        let mut sampler = Sampler::new(clock.clone());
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

        // Two increments, each below the threshold, cross the anchor cumulatively.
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
    fn test_ptp_sampling_gap_and_backward_step() {
        let clock = PtpClock::new();
        let mut sampler = Sampler::new(clock.clone());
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
        assert!(sampler.anchor.is_none());

        // The read side must also close when the monitor stops running.
        sample(&mut sampler, 0);
        sample(&mut sampler, 0);
        assert_ne!(clock.window(), CLOSED);
        thread::sleep(Duration::from_nanos(MAX_SAMPLE_AGE_NS));
        assert_eq!(clock.window(), CLOSED);
    }
}
