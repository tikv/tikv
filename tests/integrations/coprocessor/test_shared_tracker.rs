// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use std::cell::RefCell;

use futures::{FutureExt, channel::oneshot, future::pending, pin_mut};
use tracker::{FutureTrack, track};

struct PollLog<'a>(&'a RefCell<Vec<&'static str>>);

impl FutureTrack for PollLog<'_> {
    fn on_poll_begin(&mut self) {
        self.0.borrow_mut().push("begin");
    }

    fn on_poll_finish(&mut self) {
        self.0.borrow_mut().push("finish");
    }
}

#[test]
fn test_shared_tracker_finishes_each_poll() {
    let events = RefCell::new(Vec::new());
    let (tx, rx) = oneshot::channel();
    let request = track(rx, PollLog(&events));
    pin_mut!(request);

    assert!(request.as_mut().now_or_never().is_none());
    assert_eq!(*events.borrow(), ["begin", "finish"]);
    tx.send(42).unwrap();
    assert_eq!(request.as_mut().now_or_never(), Some(Ok(42)));
    assert_eq!(*events.borrow(), ["begin", "finish", "begin", "finish"]);

    // Dropping a pending request must leave its last poll balanced.
    let events = RefCell::new(Vec::new());
    assert!(
        track(pending::<()>(), PollLog(&events))
            .now_or_never()
            .is_none()
    );
    assert_eq!(*events.borrow(), ["begin", "finish"]);
}
