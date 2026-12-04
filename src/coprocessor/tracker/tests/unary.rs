// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use futures::{FutureExt, executor::block_on, future::pending};
use tikv_kv::{RocksEngine, destroy_tls_engine, set_tls_engine};
use tracker::track;

use super::TwoPollFuture;
use crate::{
    coprocessor::{
        ReqContext,
        tracker::{Tracker, TrackerState},
    },
    storage::TestEngineBuilder,
};

fn started_tracker() -> Tracker<RocksEngine> {
    let mut tracker = Tracker::new(ReqContext::default_for_test(), Default::default());
    tracker.on_scheduled();
    tracker.on_snapshot_finished();
    tracker.on_begin_all_items();
    tracker
}

#[test]
fn test_unary_tracker_finishes_each_poll() {
    set_tls_engine(TestEngineBuilder::new().build().unwrap());
    // Dropping a suspended request must leave the last poll accounted for.
    let mut cancelled = started_tracker();
    assert!(
        track(pending::<()>(), &mut cancelled)
            .now_or_never()
            .is_none()
    );
    assert!(matches!(
        cancelled.current_stage,
        TrackerState::ItemFinished(_)
    ));
    drop(cancelled);

    let mut tracker = started_tracker();
    block_on(track(TwoPollFuture { first_poll: true }, &mut tracker));
    assert!(matches!(
        tracker.current_stage,
        TrackerState::ItemFinished(_)
    ));
    assert!(tracker.total_process_time > tracker.item_process_time);
    tracker.on_finish_all_items();
    drop(tracker);
    unsafe { destroy_tls_engine::<RocksEngine>() };
}
