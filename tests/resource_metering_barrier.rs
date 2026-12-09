// Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.

use resource_metering::ResourceMeteringTag;

/// Register fresh TLS after the request finishes. The recorder processes that
/// registration and all thread sweeps serially. A sweep already in progress
/// cannot see this TLS, and the marker never shares counters with a request.
pub fn wait_for_collection(marker: ResourceMeteringTag, mut wait: impl FnMut(u64) + Send) {
    std::thread::scope(|scope| {
        scope.spawn(move || {
            let _guard = marker.attach();
            for keys in 1..=2 {
                resource_metering::record_read_keys(1);
                wait(keys);
            }
        });
    });
}
