// Copyright 2022 TiKV Project Authors. Licensed under Apache-2.0.
#![feature(trait_alias)]
#![feature(test)]

mod checkpoint_manager;
mod collector;
pub mod config;
mod endpoint;
pub mod errors;
mod event_loader;
pub mod metadata;
pub mod metrics;
pub mod observer;
pub mod router;
mod service;
mod subscription_manager;
mod subscription_track;
mod task_observer;
mod tempfiles;
// Publish it for integration test.
// Perhaps we'd better move some of then into `tikv_util`.
pub mod utils;

pub use checkpoint_manager::{GetCheckpointResult, RegionSet};
pub use collector::FlushResult;
pub use endpoint::{BackupStreamResolver, Endpoint, ObserveOp, RegionCheckpointOperation, Task};
pub use service::BackupStreamGrpcService;
pub use subscription_manager::ResolvedRegions;
