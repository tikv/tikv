# Antithesis workloads

Workload and cluster images for running TiDB v8.5.6 on Antithesis with the
instrumented TiKV on this branch. Image names in `tidb/config/docker-compose.yaml` use
the placeholder `registry.example.com`; replace it with your Antithesis registry.

## tidb

Tests an upstream TiDB v8.5.6 cluster: 3 PD, 5 TiKV, 2 TiDB, one container each. The
binaries come from tiup in an amd64 build stage, since the sandbox has no network.
Five stores with three replicas let PD move replicas between stores; each move is a
snapshot. `tikv-server` has its debug info stripped (same code): otherwise the first
stack trace it prints loads about 1.7 GB of debug info into memory per TiKV.

**Driver.** `tidb/driver/bank.py`, a Python hegel state machine using the Antithesis SDK,
in a fault-excluded container named `driver`. It follows the upstream reproduction of the
v8.5.6 "txn record found but not expected" panic (tikv/tikv#19891), on the stock binary:

- `bank.accounts` has 512 accounts of 1000 each, pre-split so every account is in a
  region of its own. Snapshots of one-row regions are generated and ingested in
  milliseconds.
- At startup the driver adds PD's `shuffle-region-scheduler` for followers and raises
  the store limits (PD HTTP API), so PD keeps moving replicas between stores.
- 16 to 64 workers run transfers against a randomly chosen TiDB. 95% of transfers have
  the same hot account on one side, so its row is always locked by someone and
  transactions keep checking each other's locks.
- Sessions turn 1PC and async commit off: the panic needs an ordinary prewrite lock.
- Each transfer is one transaction, optimistic or pessimistic, retried once on another
  node if it failed before `COMMIT` was sent.

Locally, with no faults, this gives about 4,500 SST ingests a minute with writes allowed
and about 20 commits a second.

**Properties.**

| Type | Property |
| --- | --- |
| Always | total balance is conserved |
| Always | no account balance is negative |
| Always | no acknowledged transfer is lost |
| Always | no transfer is applied that was never attempted |
| Sometimes | an optimistic transfer commits |
| Sometimes | a pessimistic transfer commits |
| Sometimes | a transfer is rejected for insufficient funds |
| Sometimes | a transfer loses a write conflict at commit |
| Sometimes | a transfer fails before commit on a server error |
| Sometimes | a commit has an unknown outcome (needs faults) |
| Sometimes | a transfer commits on retry after a connection error (needs faults) |
| Reachable | the workload starts |

The four Always checks read `SUM(balance)`, `SUM(opCount)` and the negative count in one
snapshot, on about 1 step in 21. The client's `committed` count is read before the
snapshot and `attempted` after it, so a commit with an unknown outcome can land either way.

**Sandbox size.** The Antithesis machine has 10 GB of memory and its disks are RAM
disks counted against it. An early launch with a 1 GB table failed in setup with "No
space left on device". The current table is tiny: about 0.5 GB of TiKV disk and 6 GiB
of process memory locally. TiKV's raft engine and RocksDB WAL are capped
(`purge-threshold`, `target-file-size`, `enable-log-recycle`, `max-total-wal-size`).

**Snapshot settings.** Non-default, aimed at SST ingestion during snapshot apply. The
driver injects no faults; Antithesis does.

- TiKV `server.snap-min-ingest-size = "0KB"`: every snapshot is applied by SST
  ingestion. By default one of 2MB or less is applied as plain writes.
- TiKV `raftstore.raft-log-gc-count-limit = 100`, `raft-log-gc-size-limit = "1MB"`:
  raft logs are discarded early, so a replica that falls behind needs a snapshot.
- PD `merge-schedule-limit = 0`: the one-row regions are not merged back.
- PD `scheduler-max-waiting-operator`, `max-snapshot-count`, `max-pending-peer-count`
  = 256: many replica moves at once.

**Run locally.**

```sh
cd tidb
scripts/local-run.sh 300     # build, run 5 minutes, list unmet assertions, snouty validate
```

Evidence for each run lands in `tidb/runs/<timestamp>/`. Only the Sometimes "commits on
retry after a connection error" should be listed as unmet.

Launch with faults on TiKV only: `--fault-exclusions '^(driver|pd[0-9]+|tidb[0-9]+)$'`.
PD and TiDB exit at startup when PD has no leader, which buries real TiKV exits.

**Layout.**

- `tidb/config/` is the `--config` directory: `docker-compose.yaml` only.
- `tidb/sut/` builds the `tidb-bank-sut` image and holds the PD, TiKV and TiDB configs.
- `tidb/driver/` builds the `tidb-bank-driver` image.
- `tidb/docker-compose.local.yaml` makes the SDK write to `/tmp/sdk.jsonl` locally.

**TiKV build.** `tidb/scripts/build-tikv.sh <this repo>` builds the instrumented
`tikv-server` (coverage instrumentation plus the SDK assertions in
`components/tikv_util/src/antithesis.rs`) that `tidb/sut/Dockerfile` copies into the image.

**Not done yet.**

- No eventually rule, so nothing checks durability after faults stop.
