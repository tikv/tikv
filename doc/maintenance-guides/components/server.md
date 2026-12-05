# `components/server` Maintenance Guide

## Purpose And Scope

`components/server` owns TiKV process construction and orchestration. It is the
startup and shutdown shell around the runtime subsystems. This crate should be
read as lifecycle glue, not business logic.

## Architectural Views

### Bootstrap orchestration view

- config validation and process setup
- engine assembly
- service and worker registration
- runtime startup and stop control

### Variant view

- `server.rs` drives the classic path
- `server2.rs` drives the alternate tablet-based path
- `common.rs` holds shared process capabilities

## Process Lifecycle And Startup Sequencing

- This crate is the main owner of startup sequencing for a TiKV process.
- Correct ordering is:
  config and filesystem setup, engine setup, worker/runtime setup, service
  registration, runtime start, event-loop control.
- Correct shutdown is the reverse, with extra care for in-flight service events
  and worker ownership.

Concrete startup checkpoints:

1. `TikvServerCore::init_config`, including the advisory advertised-address
   probe after config validation and fallback expansion
2. snapshot-recovery engine access and PD bootstrap, when recovery is enabled
3. `check_conflict_addr`
4. `init_fs`
5. regular engine and utility initialization
6. service registration and runtime start
7. status server start
8. service-event loop

## Data Model And Metadata Contracts

- process-level config and persisted-config contract
- store path and lock-file contract
- engine selection contract
- service event routing contract with `components/service`

High-risk config contracts:

- data-directory and engine-layout compatibility
- reserved-space behavior for recovery
- process-wide memory limits and high-water handling

## Start Here

- `components/server/src/lib.rs`
- `components/server/src/common.rs`
- `components/server/src/raft_engine_switch.rs`
- `components/server/src/server.rs`
- `components/server/src/server2.rs`
- `components/server/src/setup.rs`
- `components/server/src/signal_handler.rs`

## Must-Read File Order

1. `components/server/src/common.rs`
2. `components/server/src/setup.rs`
3. `components/server/src/server.rs`
4. `components/server/src/server2.rs`
5. `components/server/src/raft_engine_switch.rs`
6. `components/server/src/signal_handler.rs`

## Major Responsibilities

- validate and persist config
- initialize filesystem, lock files, reserved disk space, and panic markers
- create engines and engine-related helpers
- wire classic raftstore or `RaftKv2` / `raftstore-v2`, plus storage,
  coprocessor, status server, GC worker, CDC, backup, and other services
- register dynamic-config managers
- handle service pause/resume and graceful shutdown
- support both v1 and v2 engine/server startup paths

## Important Structure

- `common.rs` contains reusable server-core facilities used by different startup
  modes.
- `server.rs` is the main startup path for the existing raft-kv oriented stack.
- `server2.rs` is the analogous startup path for the `RaftKv2` /
  `raftstore-v2` stack.
- Both server paths build the unified read pool from the same startup setting,
  `resource-control.read-scheduler`. With resource control enabled, `legacy`
  derives a read controller and `group-fair` uses the manager as its policy
  provider. Transaction and Raft workers retain their separate controllers.
- `raft_engine_switch.rs` owns the online raft-engine migration helper path and
  is easy to miss when changing engine bootstrap behavior.
- `setup.rs` owns logging and early process environment setup.

## Critical Invariants

- Startup ordering matters. Many subsystems assume other pieces already exist.
- Shutdown ordering matters. Workers and services must stop after their
  dependents drain.
- In `server.rs`, `TikvServer::engines` must stay populated until `stop()`.
  `prepare_stop` uses it to disable manual compactions through the KV engine
  before workers are joined; without that, shutdown waits for an in-flight
  manual compaction that the KV engine would otherwise cancel. Threads that
  need the engines, such as the signal handler, get a clone. `server2.rs`
  (raftstore-v2) has no equivalent cancellation and needs separate handling.
- Config validation must remain backward-compatible with persisted data layout
  and engine selection.
- The effective advertised store address, and the status address when enabled,
  must be probed after config validation but before any path opens engines or
  publishes store metadata to PD. Probe failures are advisory so deployments
  using NAT, containers, Services, or load balancers remain compatible.
- Numeric advertised addresses use a synchronous fast path. Hostname resolution
  runs on TiKV's standard thread wrapper with a bounded per-endpoint wait; the
  wait timeout cannot cancel libc, NSS, or system DNS resolution, so at most two
  one-shot resolver threads may outlive the startup wait.
- Forwarded third-party logs must not expose credentials. TiKV filters
  Debug/Trace records from the affected legacy `azure_core` transport until
  an SDK upgrade, patch, or logging fix replaces that temporary mitigation.
- Service pause/resume must stay consistent with the small control plane in
  `components/service`.

## Observability And Operational Signals

- `setup.rs` applies `security.redact-info-log` to log wrappers and protobuf
  formatting. The default is `on`; explicit `false` / `"off"` disables redaction,
  and `"marker"` preserves user data inside redaction markers. Online changes
  are applied by `SecurityConfigManager` in `components/security`.
- startup and shutdown logs
- config persistence and validation output
- disk-space reservation and lock-file failures
- memory/high-water signals registered during startup
- `tikv_server_advertise_addr_probe_failure_total`, labeled by endpoint and
  bounded failure reason; startup warnings remain the primary signal when the
  advertised status endpoint itself is unreachable

Start triage with:

- startup logs from `setup.rs` and `common.rs`
- config-controller state
- process lifecycle logs in `server.rs`

## Change Management Guidance

- Treat startup ordering and stop ordering as correctness-sensitive.
- If a new subsystem is started or stopped here, update this guide and the
  matching runtime guide in the same patch.
- If a change only updates the startup path but not the operational stop path,
  it is usually incomplete.

## Change-Impact Matrix

- Startup or dependency-order changes:
  inspect `common.rs`, `setup.rs`, `server.rs`, and `src/server/raft_server.rs`
- Service wiring changes:
  inspect `server.rs` or `server2.rs`, runtime owners in `src/server`, and
  service-control consumers
- Engine bootstrap or path-selection changes:
  inspect `common.rs`, `raft_engine_switch.rs`, `server.rs`, and `server2.rs`
- Shutdown or signal changes:
  inspect `signal_handler.rs`, service-event loop handling, and the matching
  runtime stop paths

## Review Checklist

- Does the change alter startup order or create new cyclic dependencies?
- Does it register a new worker/service without adding a stop path?
- Does it change engine selection, data-path validation, or filesystem layout?
- Does it update only `server.rs` but also need parity in `server2.rs`, or the
  reverse?
- Does it alter graceful shutdown semantics?
- Does it add expensive initialization to the critical startup path?
- Does every store-bootstrap path, including snapshot recovery, run the
  advertised-address probe before engine access and PD metadata publication?
- Does a change to third-party log forwarding expose credentials or remove
  diagnostics needed for failure triage?

## Observability And Tests

- There is not much isolated test surface here; validation usually requires
  wider integration testing or startup smoke checks.
- Logging, metrics registration, and signal handling are all useful places to
  verify when process-lifecycle bugs happen.

## Common Failure Modes

- subsystem started before config or dependency is ready
- service added without a coordinated shutdown path
- persistent-data-layout mismatch after config changes
- pause/resume events not reaching the real runtime owner

## Reading Map And Companion Docs

Suggested reading order:

1. `common.rs`
2. `raft_engine_switch.rs`
3. `setup.rs`
4. `server.rs`
5. `server2.rs`
6. `signal_handler.rs`

Companion docs:

- `repo-overview.md`
- `src/server.md`
- `src/storage.md`

## Glossary

- Graceful shutdown:
  stop sequence intended to drain or stop subsystems cleanly
- Persisted config:
  config material validated against local data layout and prior runs
- Conflict address lock:
  temp-file based guard against multiple TiKV instances serving the same addr

## Related Components

- `src/server` is the runtime service stack that this crate wires together.
- `components/service` supplies the control events used for pause/resume.
