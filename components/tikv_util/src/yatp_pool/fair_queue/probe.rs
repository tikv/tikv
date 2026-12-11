// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Opt-in, per-read-pool flight recording for unary Cop queue waits.

use std::{
    hash::{DefaultHasher, Hash, Hasher},
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
        mpsc::{SyncSender, sync_channel},
    },
    thread,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

use super::{
    GroupPolicy,
    execution::{Dispatch, current_record},
};

const PREFIX: &str = "TIKV_FAIR_QUEUE_TRACE_RG_PREFIX";
const RATE: &str = "TIKV_FAIR_QUEUE_TRACE_ONE_IN";

#[derive(Debug)]
pub(super) struct QueueProbe {
    prefix: String,
    one_in: u64,
    origin: Instant,
    active: AtomicUsize,
    lost: Arc<AtomicU64>,
    tx: SyncSender<Event>,
}

pub(super) struct Claim {
    pub ns: u64,
    // Zero means the enqueue occurred outside a capture window.
    pub ready_ns: u64,
    pub level: usize,
    pub kind: &'static str,
}

struct PollEvent {
    claim: Claim,
    group: Arc<GroupPolicy>,
    record: u64,
    priority: u32,
    worker: thread::ThreadId,
    start_ns: u64,
    wall: Duration,
    cpu: Duration,
}

#[derive(Debug)]
pub struct CopQueueSample {
    probe: Arc<QueueProbe>,
    record: Option<u64>,
    pub cache_hit: Option<bool>,
    pub handler_ok: Option<bool>,
}

pub struct CopQueueSummary {
    pub read_ts: u64,
    pub source_ts: u64,
    pub connection: u64,
    pub statement: u64,
    pub store: u64,
    pub region: u64,
    pub rg: String,
    pub lifetime: Duration,
    pub snapshot_wait: Duration,
    pub process: Duration,
}

enum Event {
    Poll(PollEvent),
    Cop(CopQueueSummary, Option<u64>, Option<bool>, Option<bool>),
}

fn ns(d: Duration) -> u64 {
    d.as_nanos() as u64
}

fn selected(ts: u64, one_in: u64) -> bool {
    if ts == 0 || ts == u64::MAX {
        return false;
    }
    // TSO low bits are correlated with issuance time. Mix the whole TSO;
    // all stores running this binary make the same decision for sibling Cops.
    let mut hash = DefaultHasher::new();
    ts.hash(&mut hash);
    hash.finish().is_multiple_of(one_in)
}

impl QueueProbe {
    pub(super) fn from_env() -> Option<Arc<Self>> {
        let prefix = std::env::var(PREFIX).ok().filter(|s| !s.is_empty())?;
        let one_in = match std::env::var(RATE) {
            Err(std::env::VarError::NotPresent) => 4096,
            Ok(s) if s.parse::<u64>().is_ok_and(|n| n > 0) => s.parse().unwrap(),
            _ => {
                warn!("fair queue trace disabled: invalid sampling denominator");
                return None;
            }
        };
        let (tx, rx) = sync_channel::<Event>(8192);
        let lost = Arc::new(AtomicU64::new(0));
        let loss = lost.clone();
        // Pool token plus the source TiKV log identifies one clock domain.
        let pool = ns(SystemTime::now().duration_since(UNIX_EPOCH).ok()?);
        // Do not format logs or block on log IO on a read worker. Report any
        // gaps even if the final burst of events filled the channel.
        if let Err(err) = thread::Builder::new()
            .name("fair-queue-trace".into())
            .spawn(move || {
                for event in rx {
                    let dropped = loss.swap(0, Ordering::Relaxed);
                    if dropped != 0 {
                        warn!("fair queue trace gap"; "pool" => pool, "dropped" => dropped);
                    }
                    match event {
                        Event::Poll(p) => info!("fair queue trace poll";
                        "pool" => pool, "record" => p.record, "rg" => p.group.name(),
                        "priority" => p.priority, "level" => p.claim.level, "worker" => ?p.worker,
                        "ready_ns" => p.claim.ready_ns, "claim_ns" => p.claim.ns,
                        "poll_start_ns" => p.start_ns, "kind" => p.claim.kind,
                        "poll_wall_ns" => ns(p.wall), "poll_cpu_ns" => ns(p.cpu)),
                        Event::Cop(c, record, cache, ok) => info!("fair queue trace cop";
                        "pool" => pool, "record" => record, "rg" => c.rg,
                        "read_ts" => c.read_ts, "source_ts" => c.source_ts,
                        "conn_id" => c.connection, "stmt_id" => c.statement,
                        "store" => c.store, "region" => c.region, "cache_hit" => cache,
                        "handler_ok" => ok, "cop_ns" => ns(c.lifetime),
                        "snapshot_wait_ns" => ns(c.snapshot_wait), "process_ns" => ns(c.process)),
                    }
                }
                let dropped = loss.load(Ordering::Relaxed);
                if dropped != 0 {
                    warn!("fair queue trace gap"; "pool" => pool, "dropped" => dropped);
                }
            })
        {
            warn!("failed to start fair queue trace"; "err" => %err);
            return None;
        }
        info!("fair queue trace enabled"; "pool" => pool, "rg_prefix" => &prefix, "one_in" => one_in);
        Some(Arc::new(Self {
            prefix,
            one_in,
            origin: Instant::now(),
            active: AtomicUsize::new(0),
            lost,
            tx,
        }))
    }

    fn offset(&self, t: Instant) -> u64 {
        1 + ns(t.saturating_duration_since(self.origin))
    }

    pub(super) fn stamp(&self) -> Option<u64> {
        (self.active.load(Ordering::Acquire) != 0).then(|| self.offset(Instant::now()))
    }

    pub(super) fn watch(self: &Arc<Self>, rg: &str, ts: u64) -> Option<CopQueueSample> {
        if !rg.starts_with(&self.prefix) || !selected(ts, self.one_in) {
            return None;
        }
        self.active.fetch_add(1, Ordering::AcqRel);
        Some(CopQueueSample {
            probe: self.clone(),
            record: None,
            cache_hit: None,
            handler_ok: None,
        })
    }

    fn emit(&self, event: Event) {
        if self.tx.try_send(event).is_err() {
            self.lost.fetch_add(1, Ordering::Relaxed);
        }
    }

    pub(super) fn poll(
        &self,
        claim: Claim,
        d: &Dispatch,
        start: Instant,
        wall: Duration,
        cpu: Duration,
    ) {
        self.emit(Event::Poll(PollEvent {
            claim,
            group: d.group.policy.clone(),
            record: d.record.id,
            priority: d.queue_key.0,
            worker: thread::current().id(),
            start_ns: self.offset(start),
            wall,
            cpu,
        }));
    }
}

impl CopQueueSample {
    pub fn bind_running_task(&mut self) {
        self.record = current_record(&self.probe);
    }

    pub fn finish(self, summary: CopQueueSummary) {
        self.probe.emit(Event::Cop(
            summary,
            self.record,
            self.cache_hit,
            self.handler_ok,
        ));
    }
}

impl Drop for CopQueueSample {
    fn drop(&mut self) {
        self.probe.active.fetch_sub(1, Ordering::AcqRel);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quiet_wait_contains_actual_peer_poll() {
        use kvproto::kvrpcpb::ResourceControlContext;
        use yatp::{queue::Extras, task::future::TaskCell};

        use super::super::scheduler::tests::queue;
        use crate::{
            resource_control::TaskMetadata,
            yatp_pool::{DefaultTicker, YatpPoolBuilder},
        };

        let mut q = queue(&[10_000, 10_000]);
        let (events, capture) = sync_channel(32);
        let probe = Arc::new(QueueProbe {
            prefix: "g0".into(),
            one_in: 1,
            origin: Instant::now(),
            active: AtomicUsize::new(0),
            lost: Arc::new(AtomicU64::new(0)),
            tx: events,
        });
        Arc::get_mut(&mut Arc::get_mut(&mut q).unwrap().shared)
            .unwrap()
            .scheduler
            .probe = Some(probe.clone());
        let pool = YatpPoolBuilder::new(DefaultTicker::default())
            .thread_count(1, 1, 1)
            .build_fair_pool(q.clone());
        let submit =
            |group: &str,
             priority,
             future: std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>>| {
                let ctx = ResourceControlContext {
                    resource_group_name: group.into(),
                    override_priority: priority,
                    ..Default::default()
                };
                let metadata = TaskMetadata::from_ctx(&ctx);
                let permit = q.try_acquire(&metadata).unwrap();
                let mut extras = Extras::multilevel_default();
                extras.set_metadata(permit.metadata(metadata.to_vec()));
                pool.spawn(TaskCell::new(permit.wrap(future), extras));
            };
        let timeout = Duration::from_secs(5);
        let (entered, blocked) = sync_channel(1);
        let (release, latch) = sync_channel(1);
        submit(
            "g0",
            8,
            Box::pin(async move {
                entered.send(()).unwrap();
                latch.recv_timeout(timeout).unwrap();
            }),
        );
        blocked.recv_timeout(timeout).unwrap();

        let mut watch = q.sample_cop_queue("g0", 123).unwrap();
        let (done, completed) = sync_channel(1);
        submit(
            "g0",
            1,
            Box::pin(async move {
                watch.bind_running_task();
                done.send(watch.record.unwrap()).unwrap();
                drop(watch); // The last poll must be reported after this window ends.
            }),
        );
        submit(
            "g1",
            16,
            Box::pin(async {
                thread::sleep(Duration::from_millis(2));
            }),
        );
        release.send(()).unwrap();
        let quiet_id = completed.recv_timeout(timeout).unwrap();
        let Event::Poll(peer) = capture.recv_timeout(timeout).unwrap() else {
            panic!("peer")
        };
        let Event::Poll(quiet) = capture.recv_timeout(timeout).unwrap() else {
            panic!("quiet")
        };
        assert_eq!(quiet.record, quiet_id);
        assert_eq!(peer.group.name(), "g1");
        assert_ne!(quiet.record, peer.record);
        assert!(quiet.claim.ready_ns > 0 && quiet.claim.ready_ns <= peer.claim.ns);
        assert!(peer.claim.ns <= peer.start_ns && peer.start_ns + ns(peer.wall) <= quiet.claim.ns);
        assert!(peer.wall >= Duration::from_millis(2));
        assert_eq!(peer.claim.kind, "task");
        assert!(probe.stamp().is_none());
        pool.shutdown();
        assert!(capture.try_recv().is_err());
    }

    #[test]
    fn watch_covers_peer_claims_and_preserves_overlapping_samples() {
        let (tx, _rx) = sync_channel(1);
        let probe = Arc::new(QueueProbe {
            prefix: "quiet".into(),
            one_in: 1,
            origin: Instant::now(),
            active: AtomicUsize::new(0),
            lost: Arc::new(AtomicU64::new(0)),
            tx,
        });
        assert!(probe.watch("noisy", 123).is_none());
        assert!(probe.watch("quiet1", 0).is_none());
        assert!(probe.stamp().is_none());
        let a = probe.watch("quiet1", 123).unwrap();
        let b = probe.watch("quiet2", 124).unwrap();
        let first = probe.stamp().unwrap();
        drop(a);
        assert!(probe.stamp().unwrap() >= first);
        drop(b);
        assert!(probe.stamp().is_none());
    }
}
