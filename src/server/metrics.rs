// Copyright 2016 TiKV Project Authors. Licensed under Apache-2.0.

use std::{
    cell::{Cell, RefCell},
    time::Duration,
};

use collections::HashMap;
use kvproto::kvrpcpb::{Context, RequestOrigin};
use lazy_static::lazy_static;
use prometheus::{exponential_buckets, local::LocalIntCounter, *};
use prometheus_static_metric::*;
use tikv_util::time::Instant;

use crate::storage::ErrorHeaderKind;
pub use crate::storage::kv::metrics::{
    GcKeysCF, GcKeysCounterVec, GcKeysCounterVecInner, GcKeysDetail,
};

make_auto_flush_static_metric! {
    pub label_enum GrpcTypeKind {
        invalid,
        kv_get,
        kv_scan,
        kv_prewrite,
        kv_pessimistic_lock,
        kv_pessimistic_rollback,
        kv_commit,
        kv_cleanup,
        kv_batch_get,
        kv_batch_get_command,
        kv_batch_rollback,
        kv_txn_heart_beat,
        kv_check_txn_status,
        kv_check_secondary_locks,
        kv_scan_lock,
        kv_resolve_lock,
        kv_gc,
        kv_delete_range,
        kv_prepare_flashback_to_version,
        kv_flashback_to_version,
        raw_get,
        raw_batch_get,
        raw_batch_get_command,
        raw_scan,
        raw_batch_scan,
        raw_put,
        raw_batch_put,
        raw_delete,
        raw_delete_range,
        raw_batch_delete,
        raw_get_key_ttl,
        raw_compare_and_swap,
        raw_checksum,
        unsafe_destroy_range,
        register_lock_observer,
        check_lock_observer,
        remove_lock_observer,
        coprocessor,
        coprocessor_stream,
        raw_coprocessor,
        mvcc_get_by_key,
        mvcc_get_by_start_ts,
        split_region,
        read_index,
        check_leader,
        batch_commands,
        kv_flush,
        kv_buffer_batch_get,
        get_health_feedback,
        broadcast_txn_status,
    }

    pub label_enum GcCommandKind {
        gc,
        gc_keys,
        raw_gc_keys,
        unsafe_destroy_range,
        validate_config,
        orphan_versions,
    }

    pub label_enum SnapTask {
        send,
        send_dropped,
        recv,
        recv_dropped,
        recv_v2,
    }

    pub label_enum ResolveStore {
        resolving,
        resolve,
        failed,
        success,
        tombstone,
        not_found,
    }

    pub label_enum ReplicaReadLockCheckResult {
        unlocked,
        locked,
    }

    pub label_enum WhetherSuccess {
        success,
        fail,
    }

    pub label_enum ResourcePriority {
        high,
        medium,
        low,
        unknown,
    }

    pub label_enum RaftMessageDurationKind {
        // This duration **begins** when the RaftStore thread sends the RaftMessage to
        // the RaftClient and **ends** when the RaftMessage leaves the
        // BatchRaftMessage buffer, just before being flushed to the gRPC client.
        send_wait,
        // This duration **begins** after the send_wait finishes and continues as the
        // message is sent over the network, **ends** when the target peer receives it.
        // This metric is reported by the receiver, so it is named receive delay.
        receive_delay,
    }

    pub label_enum TxnRpcCommand {
        get, scan, batch_get, scan_lock, delete_range, prewrite, pessimistic_lock,
        pessimistic_rollback, batch_rollback, resolve_lock, commit, cleanup,
        txn_heart_beat, check_txn_status, check_secondary_locks, mvcc_get_by_key,
        mvcc_get_by_start_ts, coprocessor,
    }

    pub label_enum TxnRpcOrigin {
        tidb, ticdc, br, tiflash, unknown,
    }

    pub label_enum TxnRpcDeclarationState {
        legacy_or_missing, valid, out_of_range,
    }

    pub struct GcCommandCounterVec: LocalIntCounter {
        "type" => GcCommandKind,
    }

    pub struct SnapTaskCounterVec: LocalIntCounter {
        "type" => SnapTask,
    }

    pub struct SnapLimitTransportBytesVec:LocalIntCounter{
        "type" => SnapTask,
    }

    pub struct GcTaskCounterVec: LocalIntCounter {
        "task" => GcCommandKind,
    }

    pub struct GcTaskFailCounterVec: LocalIntCounter {
        "task" => GcCommandKind,
    }

    pub struct ResolveStoreCounterVec: LocalIntCounter {
        "type" => ResolveStore
    }

    pub struct GrpcMsgFailCounterVec: LocalIntCounter {
        "type" => GrpcTypeKind,
    }

    pub struct GrpcProxyMsgCounterVec: LocalIntCounter {
        "type" => GrpcTypeKind,
        "success" => WhetherSuccess,
    }

    pub struct GrpcMsgHistogramVec: LocalHistogram {
        "type" => GrpcTypeKind,
        "priority" => ResourcePriority,
    }

    pub struct ReplicaReadLockCheckHistogramVec: LocalHistogram {
        "result" => ReplicaReadLockCheckResult,
    }

    pub struct RaftMessageDurationVec: LocalHistogram {
        "type" => RaftMessageDurationKind,
    }

    pub struct TxnRpcCallerAuditCounterVec: LocalIntCounter {
        "command" => TxnRpcCommand,
        "request_origin" => TxnRpcOrigin,
        "declaration_state" => TxnRpcDeclarationState,
    }
}

make_static_metric! {
    pub label_enum GlobalGrpcTypeKind {
        kv_get,
    }

    pub label_enum BatchableRequestKind {
        kv_get,
        raw_get,
    }

    pub struct GrpcMsgHistogramGlobal: Histogram {
        "type" => GlobalGrpcTypeKind,
    }

    pub struct RequestBatchSizeHistogramVec: Histogram {
        "type" => BatchableRequestKind,
    }

    pub label_enum FlushReason {
        full,
        full_after_delay,
        delay,
        eof,
        wake,
    }

    pub struct RaftMessageFlushCounterVec: IntCounter {
        "reason" => FlushReason,
    }
}

lazy_static! {
    pub static ref GC_COMMAND_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "gc_command_total",
        "Total number of GC commands received.",
        &["type"]
    )
    .unwrap();
    pub static ref SNAP_TASK_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_server_snapshot_task_total",
        "Total number of snapshot task",
        &["type"]
    )
    .unwrap();
    pub static ref GC_GCTASK_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_gcworker_gc_tasks_vec",
        "Counter of gc tasks processed by gc_worker",
        &["task"]
    )
    .unwrap();
    pub static ref GC_GCTASK_FAIL_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_gcworker_gc_task_fail_vec",
        "Counter of gc tasks that is failed",
        &["task"]
    )
    .unwrap();
    pub static ref RESOLVE_STORE_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_server_resolve_store_total",
        "Total number of resolving store",
        &["type"]
    )
    .unwrap();
    pub static ref GRPC_MSG_FAIL_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_grpc_msg_fail_total",
        "Total number of handle grpc message failure",
        &["type"]
    )
    .unwrap();
    // TODO: deprecate the "name" label in v8.0.
    pub static ref GRPC_RESOURCE_GROUP_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_grpc_resource_group_total",
        "Total number of handle grpc message for each resource group",
        &["name", "resource_group"]
    )
    .unwrap();
    pub static ref GRPC_PROXY_MSG_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_grpc_proxy_msg_total",
        "Total number of handle grpc proxy message",
        &["type", "success"]
    )
    .unwrap();
    pub static ref GC_KEYS_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_gcworker_gc_keys",
        "Counter of keys affected during gc",
        &["key_mode", "cf", "tag"]
    )
    .unwrap();
    pub static ref GC_KEY_FAILURES: IntCounter = register_int_counter!(
        "tikv_gcworker_gc_key_failures",
        "Counter of gc key failures"
    ).unwrap();
    pub static ref GRPC_MSG_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_grpc_msg_duration_seconds",
        "Bucketed histogram of grpc server messages",
        &["type","priority"],
        exponential_buckets(5e-5, 2.0, 22).unwrap() // 50us ~ 104s
    )
    .unwrap();
    // `GRPC_MSG_HISTOGRAM_VEC` cannot carry the group: it is a static metric, so
    // every label value has to be a compile-time enum variant, and a group name
    // arrives as an arbitrary string from the client. Hence a second histogram,
    // without the 72-variant `type` breakdown -- crossing the two would cost
    // ~1.1M series across the fleet for no diagnostic gain.
    pub static ref GRPC_MSG_DURATION_BY_GROUP: HistogramVec = register_histogram_vec!(
        "tikv_grpc_msg_duration_seconds_by_group",
        "Bucketed histogram of grpc server message duration per resource group",
        &["resource_group"],
        by_group_buckets()
    )
    .unwrap();
    pub static ref GRPC_BATCH_COMMANDS_WAIT_HISTOGRAM: Histogram = register_histogram!(
        "tikv_grpc_batch_commands_wait_duration_seconds",
        "Bucketed histogram of grpc server batch commands waiting duration",
        exponential_buckets(5e-5, 2.0, 22).unwrap() // 50us ~ 104s
    )
    .unwrap();
    pub static ref SERVER_INFO_GAUGE_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_server_info",
        "Indicate the tikv server info, and the value is the server startup timestamp(s).",
        &["version", "hash"]
    )
    .unwrap();
    pub static ref REPLICA_READ_LOCK_CHECK_HISTOGRAM_VEC: HistogramVec =
        register_histogram_vec!(
            "tikv_replica_read_lock_check_duration_seconds",
            "Duration of memory lock checking for replica read",
            &["result"],
            exponential_buckets(1e-6f64, 4f64, 10).unwrap() // 1us ~ 262ms
        )
        .unwrap();
    pub static ref ADDRESS_RESOLVE_HISTOGRAM: Histogram =
        register_histogram!(
            "tikv_server_address_resolve_duration_secs",
            "Duration of resolving store address",
            exponential_buckets(0.0001, 2.0, 20).unwrap()
        )
        .unwrap();
    pub static ref ADVERTISE_ADDR_PROBE_FAILURE_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_server_advertise_addr_probe_failure_total",
        "Total number of advertised address probe failures",
        &["endpoint", "reason"]
    )
    .unwrap();
    pub static ref GRPC_REQUEST_SOURCE_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
            "tikv_grpc_request_source_counter_vec",
            "Counter of different sources of RPC requests",
            &["source"]
        )
        .unwrap();
    pub static ref GRPC_REQUEST_SOURCE_DURATION_VEC: IntCounterVec = register_int_counter_vec!(
            "tikv_grpc_request_source_duration_vec",
            "Total duration of different sources of RPC requests (in microseconds)",
            &["source"]
        )
        .unwrap();
    pub static ref TXN_PROTOCOL_CALLER_AUDIT_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_txn_protocol_caller_audit_total",
        "Transaction RPCs observed by protocol declaration and caller origin.",
        &["command", "request_origin", "declaration_state"]
    )
    .unwrap();
    pub static ref TXN_PROTOCOL_INCOMPATIBLE_REJECTION_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_txn_protocol_incompatible_rejection_total",
        "Transaction RPCs rejected because their protocol declaration is incompatible.",
        &["command", "request_origin", "required_semantic", "reason"]
    )
    .unwrap();
    pub static ref TXN_PROTOCOL_ADMISSION_BYPASS_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_txn_protocol_admission_bypass_total",
        "Transaction RPCs allowed despite an incompatible protocol declaration.",
        &["command", "request_origin", "reason"]
    )
    .unwrap();
    pub static ref TXN_PROTOCOL_INVALID_REQUEST_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_txn_protocol_invalid_request_total",
        "Transaction RPCs rejected because their transaction parameters are invalid.",
        &["command", "request_origin", "reason"]
    )
    .unwrap();
}

lazy_static! {
    pub static ref GRPC_MSG_HISTOGRAM_STATIC: GrpcMsgHistogramVec =
        auto_flush_from!(GRPC_MSG_HISTOGRAM_VEC, GrpcMsgHistogramVec);
    pub static ref GRPC_MSG_HISTOGRAM_GLOBAL: GrpcMsgHistogramGlobal =
        GrpcMsgHistogramGlobal::from(&GRPC_MSG_HISTOGRAM_VEC);
    pub static ref GC_COMMAND_COUNTER_VEC_STATIC: GcCommandCounterVec =
        auto_flush_from!(GC_COMMAND_COUNTER_VEC, GcCommandCounterVec);
    pub static ref SNAP_TASK_COUNTER_STATIC: SnapTaskCounterVec =
        auto_flush_from!(SNAP_TASK_COUNTER, SnapTaskCounterVec);
    pub static ref GC_GCTASK_COUNTER_STATIC: GcTaskCounterVec =
        auto_flush_from!(GC_GCTASK_COUNTER_VEC, GcTaskCounterVec);
    pub static ref GC_GCTASK_FAIL_COUNTER_STATIC: GcTaskFailCounterVec =
        auto_flush_from!(GC_GCTASK_FAIL_COUNTER_VEC, GcTaskFailCounterVec);
    pub static ref RESOLVE_STORE_COUNTER_STATIC: ResolveStoreCounterVec =
        auto_flush_from!(RESOLVE_STORE_COUNTER, ResolveStoreCounterVec);
    pub static ref GRPC_MSG_FAIL_COUNTER: GrpcMsgFailCounterVec =
        auto_flush_from!(GRPC_MSG_FAIL_COUNTER_VEC, GrpcMsgFailCounterVec);
    pub static ref TXN_PROTOCOL_CALLER_AUDIT_COUNTER: TxnRpcCallerAuditCounterVec = auto_flush_from!(
        TXN_PROTOCOL_CALLER_AUDIT_COUNTER_VEC,
        TxnRpcCallerAuditCounterVec
    );
    pub static ref GRPC_PROXY_MSG_COUNTER: GrpcProxyMsgCounterVec =
        auto_flush_from!(GRPC_PROXY_MSG_COUNTER_VEC, GrpcProxyMsgCounterVec);
    pub static ref GC_KEYS_COUNTER_STATIC: GcKeysCounterVec =
        auto_flush_from!(GC_KEYS_COUNTER_VEC, GcKeysCounterVec);
    pub static ref REPLICA_READ_LOCK_CHECK_HISTOGRAM_VEC_STATIC: ReplicaReadLockCheckHistogramVec = auto_flush_from!(
        REPLICA_READ_LOCK_CHECK_HISTOGRAM_VEC,
        ReplicaReadLockCheckHistogramVec
    );
    pub static ref SNAP_LIMIT_TRANSPORT_BYTES_COUNTER_STATIC: SnapLimitTransportBytesVec = auto_flush_from!(
        SNAP_LIMIT_TRANSPORT_BYTES_COUNTER,
        SnapLimitTransportBytesVec
    );
}

lazy_static! {
    pub static ref SEND_SNAP_HISTOGRAM: Histogram = register_histogram!(
        "tikv_server_send_snapshot_duration_seconds",
        "Bucketed histogram of server send snapshots duration",
        exponential_buckets(0.05, 2.0, 20).unwrap()
    )
    .unwrap();
    pub static ref GRPC_REQ_BATCH_COMMANDS_SIZE: Histogram = register_histogram!(
        "tikv_server_grpc_req_batch_size",
        "grpc batch size of gRPC requests",
        exponential_buckets(1f64, 2f64, 10).unwrap()
    )
    .unwrap();
    pub static ref GRPC_RESP_BATCH_COMMANDS_SIZE: Histogram = register_histogram!(
        "tikv_server_grpc_resp_batch_size",
        "grpc batch size of gRPC responses",
        exponential_buckets(1f64, 2f64, 10).unwrap()
    )
    .unwrap();
    pub static ref GC_EMPTY_RANGE_COUNTER: IntCounter = register_int_counter!(
        "tikv_storage_gc_empty_range_total",
        "Total number of empty range found by gc"
    )
    .unwrap();
    pub static ref GC_SKIPPED_COUNTER: IntCounter = register_int_counter!(
        "tikv_storage_gc_skipped_counter",
        "Total number of gc command skipped owing to optimization"
    )
    .unwrap();
    pub static ref GC_TASK_DURATION_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_gcworker_gc_task_duration_vec",
        "Duration of gc tasks execution",
        &["task"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref GC_TOO_BUSY_COUNTER: IntCounter = register_int_counter!(
        "tikv_gc_worker_too_busy",
        "Counter of occurrence of gc_worker being too busy"
    )
    .unwrap();
    pub static ref AUTO_GC_STATUS_GAUGE_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_gcworker_autogc_status",
        "State of the auto gc manager",
        &["state"]
    )
    .unwrap();
    pub static ref AUTO_GC_SAFE_POINT_GAUGE: IntGauge = register_int_gauge!(
        "tikv_gcworker_autogc_safe_point",
        "Safe point used for auto gc"
    )
    .unwrap();
    pub static ref AUTO_GC_PROCESSED_REGIONS_GAUGE_VEC: IntGaugeVec = register_int_gauge_vec!(
        "tikv_gcworker_autogc_processed_regions",
        "Processed regions by auto gc",
        &["type"]
    )
    .unwrap();
    pub static ref TTL_CHECKER_PROCESSED_REGIONS_GAUGE: IntGauge = register_int_gauge!(
        "tikv_ttl_checker_processed_regions",
        "Processed regions by ttl checker"
    )
    .unwrap();
    pub static ref TTL_CHECKER_ACTIONS_COUNTER_VEC: IntCounterVec = register_int_counter_vec!(
        "tikv_ttl_checker_actions",
        "Actions of ttl checker",
        &["type"]
    )
    .unwrap();
    pub static ref TTL_CHECKER_COMPACT_DURATION_HISTOGRAM: Histogram = register_histogram!(
        "tikv_ttl_checker_compact_duration",
        "Duration of ttl checker compact files execution",
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref TTL_CHECKER_POLL_INTERVAL_GAUGE: IntGauge = register_int_gauge!(
        "tikv_ttl_checker_poll_interval",
        "Interval of ttl checker poll"
    )
    .unwrap();
    pub static ref RAFT_MESSAGE_RECV_COUNTER: IntCounter = register_int_counter!(
        "tikv_server_raft_message_recv_total",
        "Total number of raft messages received"
    )
    .unwrap();
    pub static ref RAFT_MESSAGE_BATCH_SIZE: Histogram = register_histogram!(
        "tikv_server_raft_message_batch_size",
        "Raft messages batch size",
        exponential_buckets(1f64, 2f64, 10).unwrap()
    )
    .unwrap();
    pub static ref REPORT_FAILURE_MSG_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_server_report_failure_msg_total",
        "Total number of reporting failure messages",
        &["type", "store_id"]
    )
    .unwrap();
    pub static ref RAFT_CLIENT_WAIT_CONN_READY_DURATION_HISTOGRAM_VEC: HistogramVec = register_histogram_vec!(
        "tikv_server_raft_client_wait_ready_duration",
        "Duration of wait raft client connection ready",
        &["to"],
        exponential_buckets(5e-5, 2.0, 22).unwrap() // 50us ~ 104s
    )
    .unwrap();
    pub static ref RAFT_MESSAGE_DURATION_VEC: HistogramVec = register_histogram_vec!(
        "tikv_server_raft_message_duration_seconds",
        "Duration of raft messages.",
        &["type"],
        exponential_buckets(0.00001, 2.0, 26).unwrap()
    )
    .unwrap();
    pub static ref RAFT_MESSAGE_FLUSH_COUNTER: RaftMessageFlushCounterVec =
        register_static_int_counter_vec!(
            RaftMessageFlushCounterVec,
            "tikv_server_raft_message_flush_total",
            "Total number of raft messages flushed immediately",
            &["reason"]
        )
        .unwrap();
    pub static ref CONFIG_ROCKSDB_DB_GAUGE: GaugeVec = register_gauge_vec!(
        "tikv_config_rocksdb_db",
        "DB Config information of rocksdb",
        &["db", "name"]
    )
    .unwrap();
    pub static ref CONFIG_ROCKSDB_CF_GAUGE: GaugeVec = register_gauge_vec!(
        "tikv_config_rocksdb_cf",
        "CF Config information of rocksdb",
        &["cf", "name"]
    )
    .unwrap();
    pub static ref CONFIG_FLOW_CONTROL_GAUGE: GaugeVec = register_gauge_vec!(
        "tikv_config_flow_control",
        "Config information of flow control",
        &["name"]
    )
    .unwrap();
    pub static ref REQUEST_BATCH_SIZE_HISTOGRAM_VEC: RequestBatchSizeHistogramVec =
        register_static_histogram_vec!(
            RequestBatchSizeHistogramVec,
            "tikv_server_request_batch_size",
            "Size of request batch input",
            &["type"],
            vec![1.0, 2.0, 4.0, 8.0, 12.0, 16.0, 20.0, 24.0, 28.0, 32.0, 64.0]
        )
        .unwrap();
    pub static ref CPU_CORES_QUOTA_GAUGE: Gauge = register_gauge!(
        "tikv_server_cpu_cores_quota",
        "Total CPU cores quota for TiKV server"
    )
    .unwrap();
    pub static ref MEM_TRACE_SUM_GAUGE: IntGaugeVec = register_int_gauge_vec!(
        "tikv_server_mem_trace_sum",
        "The sum of memory trace for TiKV server",
        &["name"]
    )
    .unwrap();
    pub static ref MEMORY_USAGE_GAUGE: IntGauge =
        register_int_gauge!("tikv_server_memory_usage", "Memory usage for the instance").unwrap();
    pub static ref RAFT_APPEND_REJECTS: IntCounter = register_int_counter!(
        "tikv_server_raft_append_rejects",
        "Count for rejected Raft append messages"
    )
    .unwrap();
    pub static ref RAFT_SNAPSHOT_REJECTS: IntCounter = register_int_counter!(
        "tikv_server_raft_snapshot_rejects",
        "Count for rejected Raft snapshot messages"
    )
    .unwrap();
    pub static ref SNAP_LIMIT_TRANSPORT_BYTES_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_snapshot_limit_transport_bytes",
        "Total snapshot limit transport used",
        &["type"],
    )
    .unwrap();
    pub static ref MEMORY_LIMIT_GAUGE: Gauge = register_gauge!(
        "tikv_server_memory_quota_bytes",
        "Total memory bytes quota for TiKV server"
    )
    .unwrap();
}

lazy_static! {
    pub static ref RAFT_MESSAGE_DURATION: RaftMessageDurationVec =
        auto_flush_from!(RAFT_MESSAGE_DURATION_VEC, RaftMessageDurationVec);
}

make_auto_flush_static_metric! {
    pub label_enum RequestStatusKind {
        all,
        success,
        err_timeout,
        err_empty_request,
        err_other,
        err_io,
        err_server,
        err_invalid_resp,
        err_invalid_req,
        err_not_leader,
        err_region_not_found,
        err_key_not_in_region,
        err_epoch_not_match,
        err_txn_protocol_incompatible,
        err_server_is_busy,
        err_stale_command,
        err_store_not_match,
        err_raft_entry_too_large,
        err_leader_memory_lock_check,
        err_read_index_not_ready,
        err_proposal_in_merging_mode,
        err_data_is_not_ready,
        err_region_not_initialized,
        err_disk_full,
        err_recovery_in_progress,
        err_flashback_in_progress,
        err_buckets_version_not_match,
        err_undetermind,
    }

    pub label_enum RequestTypeKind {
        write,
        snapshot,
        // exclude those handled by raftstore
        snapshot_local_read,
        // If async snapshot is involved with read index request(due to lease
        // expire or explicitly specified), the async snapshot duration will
        // includes the duration before raft leader propsoe it (snapshot_read_index_propose_wait)
        // and the time used for checking quorum (snapshot_read_index_confirm).
        snapshot_read_index_propose_wait,
        snapshot_read_index_confirm,
    }

    pub struct AsyncRequestsCounterVec: LocalIntCounter {
        "type" => RequestTypeKind,
        "status" => RequestStatusKind,
    }

    pub struct AsyncRequestsDurationVec: LocalHistogram {
        "type" => RequestTypeKind,
    }
}

impl From<ErrorHeaderKind> for RequestStatusKind {
    fn from(kind: ErrorHeaderKind) -> Self {
        match kind {
            ErrorHeaderKind::NotLeader => RequestStatusKind::err_not_leader,
            ErrorHeaderKind::RegionNotFound => RequestStatusKind::err_region_not_found,
            ErrorHeaderKind::KeyNotInRegion => RequestStatusKind::err_key_not_in_region,
            ErrorHeaderKind::EpochNotMatch => RequestStatusKind::err_epoch_not_match,
            ErrorHeaderKind::TxnProtocolIncompatible => {
                RequestStatusKind::err_txn_protocol_incompatible
            }
            ErrorHeaderKind::ServerIsBusy => RequestStatusKind::err_server_is_busy,
            ErrorHeaderKind::StaleCommand => RequestStatusKind::err_stale_command,
            ErrorHeaderKind::StoreNotMatch => RequestStatusKind::err_store_not_match,
            ErrorHeaderKind::RaftEntryTooLarge => RequestStatusKind::err_raft_entry_too_large,
            ErrorHeaderKind::ReadIndexNotReady => RequestStatusKind::err_read_index_not_ready,
            ErrorHeaderKind::ProposalInMergeMode => RequestStatusKind::err_proposal_in_merging_mode,
            ErrorHeaderKind::DataNotReady => RequestStatusKind::err_data_is_not_ready,
            ErrorHeaderKind::RegionNotInitialized => RequestStatusKind::err_region_not_found,
            ErrorHeaderKind::DiskFull => RequestStatusKind::err_disk_full,
            ErrorHeaderKind::RecoveryInProgress => RequestStatusKind::err_recovery_in_progress,
            ErrorHeaderKind::FlashbackInProgress => RequestStatusKind::err_flashback_in_progress,
            ErrorHeaderKind::BucketsVersionNotMatch => {
                RequestStatusKind::err_buckets_version_not_match
            }
            ErrorHeaderKind::Other => RequestStatusKind::err_other,
        }
    }
}

lazy_static! {
    pub static ref ASYNC_REQUESTS_COUNTER: IntCounterVec = register_int_counter_vec!(
        "tikv_storage_engine_async_request_total",
        "Total number of engine asynchronous requests",
        &["type", "status"]
    )
    .unwrap();
    pub static ref ASYNC_REQUESTS_DURATIONS: HistogramVec = register_histogram_vec!(
        "tikv_storage_engine_async_request_duration_seconds",
        "Bucketed histogram of processing successful asynchronous requests.",
        &["type"],
        exponential_buckets(0.00001, 2.0, 32).unwrap() // 10us ~ 42949s.
    )
    .unwrap();
}

lazy_static! {
    pub static ref ASYNC_REQUESTS_COUNTER_VEC: AsyncRequestsCounterVec =
        auto_flush_from!(ASYNC_REQUESTS_COUNTER, AsyncRequestsCounterVec);
    pub static ref ASYNC_REQUESTS_DURATIONS_VEC: AsyncRequestsDurationVec =
        auto_flush_from!(ASYNC_REQUESTS_DURATIONS, AsyncRequestsDurationVec);
}

/// Buckets for the per-group end-to-end histogram: 100us to ~13s on the same
/// power-of-two grid as the fleet-wide parents, so a group's percentile lines
/// up with the fleet's. The parents' tails into microseconds and hours are
/// dropped, since every per-group series is paid for once per group per store.
pub fn by_group_buckets() -> Vec<f64> {
    exponential_buckets(1e-4, 2.0, 18).unwrap()
}

/// Buckets for the per-group wait histogram: 100us to ~100ms on the same grid.
/// A wait is one stage of a request, and past 100ms the request has already
/// missed its deadline whichever stage ate it; the end-to-end histogram keeps
/// the tail.
pub fn by_group_wait_buckets() -> Vec<f64> {
    exponential_buckets(1e-4, 2.0, 11).unwrap()
}

struct LocalRequestSourceMetrics {
    pub count: LocalIntCounter,
    pub duration_us: LocalIntCounter,
}

impl LocalRequestSourceMetrics {
    fn new(source: &str) -> Self {
        LocalRequestSourceMetrics {
            count: GRPC_REQUEST_SOURCE_COUNTER_VEC
                .with_label_values(&[source])
                .local(),
            duration_us: GRPC_REQUEST_SOURCE_DURATION_VEC
                .with_label_values(&[source])
                .local(),
        }
    }
}

/// Returns the normalized caller origin for a transaction RPC.
pub fn get_txn_rpc_origin(ctx: &Context) -> TxnRpcOrigin {
    match ctx.get_request_origin() {
        RequestOrigin::RequestOriginTiDb => TxnRpcOrigin::tidb,
        RequestOrigin::RequestOriginTiCdc => TxnRpcOrigin::ticdc,
        RequestOrigin::RequestOriginBr => TxnRpcOrigin::br,
        RequestOrigin::RequestOriginTiFlash => TxnRpcOrigin::tiflash,
        RequestOrigin::RequestOriginUnknown => TxnRpcOrigin::unknown,
    }
}

pub fn record_txn_protocol_caller_audit(
    ctx: &Context,
    command: TxnRpcCommand,
    declaration_state: TxnRpcDeclarationState,
) {
    TXN_PROTOCOL_CALLER_AUDIT_COUNTER
        .get(command)
        .get(get_txn_rpc_origin(ctx))
        .get(declaration_state)
        .inc();
}

pub fn record_txn_protocol_incompatible_rejection(
    ctx: &Context,
    command: TxnRpcCommand,
    required_semantic: &'static str,
    reason: &'static str,
) {
    TXN_PROTOCOL_INCOMPATIBLE_REJECTION_COUNTER_VEC
        .with_label_values(&[
            command.get_str(),
            get_txn_rpc_origin(ctx).get_str(),
            required_semantic,
            reason,
        ])
        .inc();
}

pub fn record_txn_protocol_admission_bypass(
    ctx: &Context,
    command: TxnRpcCommand,
    reason: &'static str,
) {
    TXN_PROTOCOL_ADMISSION_BYPASS_COUNTER_VEC
        .with_label_values(&[command.get_str(), get_txn_rpc_origin(ctx).get_str(), reason])
        .inc();
}

pub fn record_invalid_txn_request(ctx: &Context, command: TxnRpcCommand, reason: &'static str) {
    TXN_PROTOCOL_INVALID_REQUEST_COUNTER_VEC
        .with_label_values(&[command.get_str(), get_txn_rpc_origin(ctx).get_str(), reason])
        .inc();
}

thread_local! {
    static REQUEST_SOURCE_METRICS_MAP: RefCell<HashMap<String, LocalRequestSourceMetrics>> = RefCell::new(HashMap::default());

    static LAST_LOCAL_FLUSH_TIME: Cell<Instant> = Cell::new(Instant::now_coarse());
}

pub fn record_request_source_metrics(source: String, duration: Duration) {
    let need_flush = LAST_LOCAL_FLUSH_TIME.with(|last_local_flush_time| {
        let now = Instant::now_coarse();
        if now - last_local_flush_time.get() > Duration::from_secs(1) {
            last_local_flush_time.set(now);
            true
        } else {
            false
        }
    });
    REQUEST_SOURCE_METRICS_MAP.with(|map| {
        let mut map = map.borrow_mut();
        let metrics = map
            .entry(source)
            .or_insert_with_key(|k| LocalRequestSourceMetrics::new(k));
        metrics.count.inc();
        metrics.duration_us.inc_by(duration.as_micros() as u64);
        if need_flush {
            metrics.count.flush();
            metrics.duration_us.flush();
        }
    });
}

impl From<u64> for ResourcePriority {
    fn from(priority: u64) -> Self {
        // the mapping definition of priority in TIDB repo,
        // see: https://github.com/tikv/tikv/blob/a0dbe2d0b893489015fc99ae73c6646f7989fe32/components/resource_control/src/resource_group.rs#L79-L89
        if priority == 0 {
            Self::unknown
        } else if priority < 6 {
            Self::low
        } else if priority < 11 {
            Self::medium
        } else {
            Self::high
        }
    }
}
