// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

//! Antithesis exploration assertions around splits, snapshot applies and lock
//! conflicts, and counters for the steps that lead to a stale lock. State is
//! per process, so "on this store".

use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
    sync::atomic::{AtomicU64, Ordering},
    time::{Duration, Instant},
};

use antithesis_sdk::{assert_reachable, assert_sometimes};
use lazy_static::lazy_static;
use serde_json::json;

const NEAR_MS: u64 = 10;
const NEVER: u64 = u64::MAX;

lazy_static! {
    static ref START: Instant = Instant::now();
}

static SNAP_APPLYING: AtomicU64 = AtomicU64::new(0);
static LAST_SNAP_APPLY_MS: AtomicU64 = AtomicU64::new(NEVER);
static LAST_COMMIT_MS: AtomicU64 = AtomicU64::new(NEVER);
static LAST_SPLIT_MS: AtomicU64 = AtomicU64::new(NEVER);

fn now_ms() -> u64 {
    START.elapsed().as_millis() as u64
}

fn near(last: &AtomicU64) -> bool {
    let last = last.load(Ordering::Relaxed);
    last != NEVER && now_ms().saturating_sub(last) <= NEAR_MS
}

fn snap_applying_or_near() -> bool {
    SNAP_APPLYING.load(Ordering::Relaxed) > 0 || near(&LAST_SNAP_APPLY_MS)
}

pub fn init() {
    antithesis_sdk::antithesis_init();
    lazy_static::initialize(&START);
    std::thread::Builder::new()
        .name("antithesis-stats".to_owned())
        .spawn(|| {
            loop {
                std::thread::sleep(Duration::from_secs(10));
                warn!("antithesis step counters";
                    "snap_applies" => SNAP_APPLIES.load(Ordering::Relaxed),
                    "ingests" => INGESTS.load(Ordering::Relaxed),
                    "ingests_seq_advanced" => INGESTS_SEQ_ADVANCED.load(Ordering::Relaxed),
                    "commits" => COMMITS.load(Ordering::Relaxed),
                    "lock_checks" => LOCK_CHECKS.load(Ordering::Relaxed),
                    "stale_lock_checks" => STALE_LOCK_CHECKS.load(Ordering::Relaxed),
                    "stale_lock_rewrites" => STALE_LOCK_REWRITES.load(Ordering::Relaxed),
                    "stale_lock_rollbacks" => STALE_LOCK_ROLLBACKS.load(Ordering::Relaxed),
                );
            }
        })
        .unwrap();
}

static INGESTS: AtomicU64 = AtomicU64::new(0);
static INGESTS_SEQ_ADVANCED: AtomicU64 = AtomicU64::new(0);
static SNAP_APPLIES: AtomicU64 = AtomicU64::new(0);
static COMMITS: AtomicU64 = AtomicU64::new(0);
static LOCK_CHECKS: AtomicU64 = AtomicU64::new(0);
static STALE_LOCK_CHECKS: AtomicU64 = AtomicU64::new(0);
static STALE_LOCK_REWRITES: AtomicU64 = AtomicU64::new(0);
static STALE_LOCK_ROLLBACKS: AtomicU64 = AtomicU64::new(0);

/// Called after each SST ingest. `seq_advanced` is whether the engine's
/// sequence number moved across the ingest: an ingest that is assigned a
/// sequence number publishes one, and only those can race with a write. A
/// concurrent write also advances it, so this over-counts slightly.
pub fn ingested(allow_write: bool, seq_advanced: bool) {
    INGESTS.fetch_add(1, Ordering::Relaxed);
    if allow_write && seq_advanced {
        INGESTS_SEQ_ADVANCED.fetch_add(1, Ordering::Relaxed);
    }
}

// Fingerprints of recently committed (key, start_ts) pairs. A commit holds the
// key's latch until it is applied, so a later lock check on the same key that
// still finds this transaction's lock read a stale view of the engine.
const RECENT_COMMITS: usize = 1 << 16;
lazy_static! {
    static ref COMMITTED: Vec<AtomicU64> = (0..RECENT_COMMITS).map(|_| AtomicU64::new(0)).collect();
}

fn fingerprint(key: &[u8], start_ts: u64) -> u64 {
    let mut hasher = DefaultHasher::new();
    key.hash(&mut hasher);
    start_ts.hash(&mut hasher);
    hasher.finish() | 1
}

fn committed_recently(key: &[u8], start_ts: u64) -> bool {
    let print = fingerprint(key, start_ts);
    COMMITTED[print as usize % RECENT_COMMITS].load(Ordering::Relaxed) == print
}

pub struct SnapApplyGuard;

impl Drop for SnapApplyGuard {
    fn drop(&mut self) {
        LAST_SNAP_APPLY_MS.store(now_ms(), Ordering::Relaxed);
        SNAP_APPLYING.fetch_sub(1, Ordering::Relaxed);
    }
}

pub fn snap_apply(region_id: u64) -> SnapApplyGuard {
    SNAP_APPLIES.fetch_add(1, Ordering::Relaxed);
    SNAP_APPLYING.fetch_add(1, Ordering::Relaxed);
    let details = json!({ "region_id": region_id });
    assert_reachable!("a snapshot is applied", &details);
    assert_sometimes!(
        near(&LAST_COMMIT_MS),
        "a snapshot is applied within 10 ms of a commit on this store",
        &details
    );
    assert_sometimes!(
        near(&LAST_SPLIT_MS),
        "a snapshot is applied within 10 ms of a split on this store",
        &details
    );
    SnapApplyGuard
}

/// Called when a commit has written its commit record and released its lock.
pub fn txn_committed(key: &[u8], start_ts: u64) {
    COMMITS.fetch_add(1, Ordering::Relaxed);
    let print = fingerprint(key, start_ts);
    COMMITTED[print as usize % RECENT_COMMITS].store(print, Ordering::Relaxed);
}

pub fn txn_commit() {
    LAST_COMMIT_MS.store(now_ms(), Ordering::Relaxed);
    assert_sometimes!(
        snap_applying_or_near(),
        "a transaction commits while or just after a snapshot is applied on this store",
        &json!({})
    );
}

/// Called when CheckTxnStatus finds the primary lock. Returns whether that
/// lock belongs to a transaction this store already committed.
pub fn lock_checked(key: &[u8], lock_ts: u64) -> bool {
    LOCK_CHECKS.fetch_add(1, Ordering::Relaxed);
    let stale = committed_recently(key, lock_ts);
    if stale {
        // A commit whose raft write failed leaves its lock behind too, so
        // this alone does not prove a stale read.
        STALE_LOCK_CHECKS.fetch_add(1, Ordering::Relaxed);
        warn!("CheckTxnStatus found the lock of a committed transaction"; "start_ts" => lock_ts);
    }
    assert_sometimes!(
        stale,
        "CheckTxnStatus finds the lock of a transaction this store already committed",
        &json!({ "start_ts": lock_ts })
    );
    stale
}

pub fn stale_lock_rewritten(lock_ts: u64) {
    STALE_LOCK_REWRITES.fetch_add(1, Ordering::Relaxed);
    warn!("CheckTxnStatus rewrote the lock of a committed transaction"; "start_ts" => lock_ts);
    assert_reachable!(
        "CheckTxnStatus rewrites the lock of a committed transaction",
        &json!({ "start_ts": lock_ts })
    );
}

pub fn stale_lock_rolled_back(lock_ts: u64) {
    STALE_LOCK_ROLLBACKS.fetch_add(1, Ordering::Relaxed);
    warn!("CheckTxnStatus rolls back the lock of a committed transaction"; "start_ts" => lock_ts);
}

pub fn lock_conflict(min_commit_ts_pushed: bool) {
    let details = json!({ "min_commit_ts_pushed": min_commit_ts_pushed });
    assert_reachable!("CheckTxnStatus finds a live lock", &details);
    assert_sometimes!(
        snap_applying_or_near(),
        "CheckTxnStatus finds a live lock while or just after a snapshot is applied on this store",
        &details
    );
    assert_sometimes!(
        snap_applying_or_near() && near(&LAST_COMMIT_MS),
        "CheckTxnStatus finds a live lock near both a snapshot apply and a commit on this store",
        &details
    );
}

pub fn lock_rollback() {
    assert_sometimes!(
        snap_applying_or_near(),
        "an expired lock is rolled back while or just after a snapshot is applied on this store",
        &json!({})
    );
}

pub fn region_split(region_id: u64) {
    LAST_SPLIT_MS.store(now_ms(), Ordering::Relaxed);
    let details = json!({ "region_id": region_id });
    assert_reachable!("a region splits", &details);
    assert_sometimes!(
        snap_applying_or_near(),
        "a region splits while or just after a snapshot is applied on this store",
        &details
    );
}
