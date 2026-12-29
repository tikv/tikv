// Copyright 2021 TiKV Project Authors. Licensed under Apache-2.0.

use std::sync::{Mutex, MutexGuard};

static RESOURCE_METERING_TEST_LOCK: Mutex<()> = Mutex::new(());

/// Serializes in-process `resource_metering::` integration tests because they
/// share process-global `IO_COLLECTION_CONFIG` switches and failpoints.
/// Whole-binary `integrations` runs still rely on `nextest` process isolation
/// against `ServerCluster` tests in other modules that initialize
/// `resource_metering`.
pub(crate) fn lock_resource_metering_test() -> MutexGuard<'static, ()> {
    RESOURCE_METERING_TEST_LOCK
        .lock()
        .unwrap_or_else(|e| e.into_inner())
}

pub mod test_read_keys;
pub mod test_suite;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod test_dynamic_config;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod test_receiver;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod test_pubsub;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod test_cpu;

#[cfg(any(target_os = "linux", target_os = "macos"))]
pub mod test_io_paths;
