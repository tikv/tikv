"""Bank workload against a TiDB cluster, run as one hegel test case.

State: ``bank.accounts(account_id, balance, opCount, pad)`` with ``ACCOUNTS`` rows
of ``INITIAL_BALANCE`` each, pre-split so every account is in a region of its
own, and two client-side counters, ``attempted`` and ``committed``.

Transfers move money between two accounts in one transaction and bump
``opCount`` on both. Nearly all of them have the same hot account on one side,
so its row is always locked by someone and transactions keep running into each
other's locks. Plain reads of the hot account meet those locks too. Splits cut
regions under the workload, half of them the hot account's own region.
Verifications read all three sums in one snapshot.

The shape follows the upstream reproduction of the v8.5.6 "txn record found but
not expected" panic (tikv/tikv#19891): many tiny regions that PD keeps moving
between stores, so snapshots are ingested constantly, under a stream of
two-phase commits on one contended row.

``committed`` is a lower bound on what the database must hold and ``attempted``
an upper bound, so a transfer whose outcome the client never learned can land
either way without failing a check.
"""

from __future__ import annotations

import contextlib
import enum
import json
import multiprocessing
import os
import random
import threading
import time
import urllib.request

import hegel
import pymysql
from antithesis.assertions import always, reachable, sometimes
from antithesis.lifecycle import setup_complete
from hegel import generators as gs

NODES = [
    (host, int(port))
    for host, port in (n.split(":") for n in os.environ.get("TIDB_NODES", "tidb1:4000,tidb2:4000").split(","))
]
PD_NODES = os.environ.get("PD_NODES", "pd1:2379,pd2:2379,pd3:2379").split(",")
ACCOUNTS = int(os.environ.get("BANK_ACCOUNTS", "512"))
PAD_BYTES = int(os.environ.get("BANK_PAD_BYTES", "16"))
LOAD_BATCH = 1000
LOAD_WORKERS = 8
SUMS = "SELECT /*+ USE_INDEX(accounts, sums) */"
# Account ids are STRIDE apart and the table is pre-split on those boundaries.
STRIDE = 1_000_000
HOT_PERCENT = int(os.environ.get("BANK_HOT_PERCENT", "95"))
WORKERS = int(os.environ.get("BANK_WORKERS", "64"))
# Background writers keep every store's kv engine busy: the ingest race needs a
# write to land inside a very short window, so it scales with the write rate.
BACKGROUND_PROCESSES = int(os.environ.get("BANK_BACKGROUND_PROCESSES", "4"))
BACKGROUND_THREADS = int(os.environ.get("BANK_BACKGROUND_THREADS", "16"))
# The background writers share this many rows. Fewer rows means more commits
# that another transaction is waiting on, but lock waits then cut the write
# rate: 64 rows cost a factor of six. One thread in four reads those rows
# instead: a read that meets a lock checks its owner.
BACKGROUND_ROWS = int(os.environ.get("BANK_BACKGROUND_ROWS", "512"))
# Replica moves per minute that PD may start on each store.
STORE_LIMIT = int(os.environ.get("BANK_STORE_LIMIT", "100000"))
# Threads that ask PD to move follower replicas, on top of its shuffle
# scheduler: every move ends in a snapshot ingest on the receiving store.
MOVER_THREADS = int(os.environ.get("BANK_MOVER_THREADS", "8"))
INITIAL_BALANCE = int(os.environ.get("BANK_INITIAL_BALANCE", "1000"))
MAX_AMOUNT = int(os.environ.get("BANK_MAX_AMOUNT", "150"))
TOTAL = ACCOUNTS * INITIAL_BALANCE


def account_id(index: int) -> int:
    return index * STRIDE + STRIDE // 2


HOT_ACCOUNT = account_id(ACCOUNTS // 2)

CONNECT_TIMEOUT = 2
IO_TIMEOUT = 5
LOCK_WAIT_TIMEOUT = 2
LOCK_WAIT_TIMEOUT_CODE = 1205
SPLIT_NEAR_SECONDS = 1.0
# Splits are much faster than transfers, so they are rate-limited.
SPLIT_INTERVAL = 2.0
WORKLOAD_ACTIVE = "/workload-active"

# Server errors that mean the transaction did not commit: write conflict,
# retryable txn, lock wait timeout, deadlock.
NOT_COMMITTED_CODES = {9007, 8002, 8005, 8022, 1205, 1213}
# Client-side codes pymysql uses for a lost or refused connection.
CONNECTION_CODES = {2003, 2006, 2013}


class Outcome(enum.Enum):
    COMMITTED = "committed"
    INSUFFICIENT_FUNDS = "insufficient_funds"
    ABORTED = "aborted"  # failed before COMMIT was sent, so it did not commit
    CONFLICT = "conflict"  # the server rejected COMMIT, so it did not commit
    UNKNOWN = "unknown"  # COMMIT was sent and no answer arrived


def is_connection_error(exc: BaseException) -> bool:
    if isinstance(exc, (OSError, pymysql.err.InterfaceError)):
        return True
    return isinstance(exc, pymysql.err.OperationalError) and bool(exc.args) and exc.args[0] in CONNECTION_CODES


def is_lock_wait_timeout(exc: BaseException) -> bool:
    return isinstance(exc, pymysql.err.MySQLError) and bool(exc.args) and exc.args[0] == LOCK_WAIT_TIMEOUT_CODE


def connect(node: tuple[str, int], database: str | None = "bank") -> pymysql.connections.Connection:
    db = pymysql.connect(
        host=node[0],
        port=node[1],
        user="root",
        database=database,
        autocommit=True,
        connect_timeout=CONNECT_TIMEOUT,
        read_timeout=IO_TIMEOUT,
        write_timeout=IO_TIMEOUT,
    )
    with db.cursor() as cur:
        cur.execute(f"SET SESSION innodb_lock_wait_timeout = {LOCK_WAIT_TIMEOUT}")
        # Plain two-phase commit: the panic needs an ordinary prewrite lock
        # that another transaction finds and checks.
        cur.execute("SET SESSION tidb_enable_1pc = OFF, tidb_enable_async_commit = OFF")
    return db


class Bank:
    def __init__(self) -> None:
        self.attempted = 0
        self.committed = 0
        self.outcomes: dict[str, int] = {o.value: 0 for o in Outcome}
        self.splits = 0
        self.last_split = float("-inf")
        self.last_hot_split = float("-inf")
        self._lock = threading.Lock()
        self._idle: dict[tuple[str, int], list[pymysql.connections.Connection]] = {n: [] for n in NODES}

    @contextlib.contextmanager
    def connection(self, node: tuple[str, int]):
        """A connection to ``node`` for one transaction. It goes back to the
        pool only if the block finished cleanly."""
        with self._lock:
            db = self._idle[node].pop() if self._idle[node] else None
        if db is None:
            db = connect(node)
        ok = False
        try:
            yield db
            ok = True
        finally:
            if ok:
                with self._lock:
                    self._idle[node].append(db)
            else:
                with contextlib.suppress(Exception):
                    db.close()

    def transfer(self, node, *, source: int, dest: int, amount: int, optimistic: bool) -> tuple[Outcome, bool, bool]:
        """Run one transfer attempt. Returns the outcome, whether it failed on
        the connection rather than on a server error, and whether it timed out
        waiting for another transaction's lock."""
        with self._lock:
            self.attempted += 1
        try:
            with self.connection(node) as db, db.cursor() as cur:
                try:
                    cur.execute("BEGIN OPTIMISTIC" if optimistic else "BEGIN PESSIMISTIC")
                    cur.execute("SELECT balance FROM accounts WHERE account_id = %s FOR UPDATE", (source,))
                    (balance,) = cur.fetchone()
                    if balance < amount:
                        cur.execute("ROLLBACK")
                        return self._record(Outcome.INSUFFICIENT_FUNDS), False, False
                    cur.execute(
                        "UPDATE accounts SET balance = balance - %s, opCount = opCount + 1 WHERE account_id = %s",
                        (amount, source),
                    )
                    cur.execute(
                        "UPDATE accounts SET balance = balance + %s, opCount = opCount + 1 WHERE account_id = %s",
                        (amount, dest),
                    )
                except Exception as exc:
                    self._record(Outcome.ABORTED)
                    raise _Done(Outcome.ABORTED, is_connection_error(exc), is_lock_wait_timeout(exc)) from exc
                try:
                    cur.execute("COMMIT")
                except Exception as exc:
                    code = exc.args[0] if isinstance(exc, pymysql.err.MySQLError) and exc.args else None
                    outcome = Outcome.CONFLICT if code in NOT_COMMITTED_CODES else Outcome.UNKNOWN
                    self._record(outcome)
                    raise _Done(outcome, is_connection_error(exc), False) from exc
                with self._lock:
                    self.committed += 1
                return self._record(Outcome.COMMITTED), False, False
        except _Done as done:
            return done.outcome, done.connection_error, done.lock_wait_timeout
        except Exception as exc:
            # Could not get a connection: nothing was sent.
            return self._record(Outcome.ABORTED), is_connection_error(exc), False

    def read(self, node, account: int) -> None:
        """Read one account outside a transaction. A read that meets another
        transaction's lock has to check that transaction's status."""
        try:
            with self.connection(node) as db, db.cursor() as cur:
                cur.execute("SELECT balance FROM accounts WHERE account_id = %s", (account,))
                cur.fetchone()
        except Exception:
            pass

    def split(self, node, key: int, hot: bool) -> bool:
        with self._lock:
            now = time.monotonic()
            if now - self.last_split < SPLIT_INTERVAL:
                return False
            self.last_split = now
        try:
            with self.connection(node) as db, db.cursor() as cur:
                cur.execute("SET SESSION tidb_wait_split_region_finish = 0")
                cur.execute(f"SPLIT TABLE accounts BY ({key})")
        except Exception:
            return False
        with self._lock:
            self.splits += 1
            if hot:
                self.last_hot_split = time.monotonic()
        return True

    def _record(self, outcome: Outcome) -> Outcome:
        with self._lock:
            self.outcomes[outcome.value] += 1
        return outcome

    def verify(self, node) -> None:
        """Read the three sums in one snapshot and check them. ``committed``
        is read before the snapshot and ``attempted`` after it. A failed read
        says nothing."""
        committed = self.committed
        try:
            with self.connection(node) as db, db.cursor() as cur:
                cur.execute(f"{SUMS} SUM(balance), SUM(opCount), SUM(balance < 0) FROM accounts")
                balance, ops, negative = (int(v) for v in cur.fetchone())
        except Exception:
            return
        attempted = self.attempted
        details = {
            "node": node[0],
            "sum_balance": balance,
            "expected_total": TOTAL,
            "sum_opcount": ops,
            "committed": committed,
            "attempted": attempted,
            "negative_accounts": negative,
        }
        always(balance == TOTAL, "total balance is conserved", details)
        always(negative == 0, "no account balance is negative", details)
        always(ops % 2 == 0 and ops >= 2 * committed, "no acknowledged transfer is lost", details)
        always(ops <= 2 * attempted, "no transfer is applied that was never attempted", details)


def pd_request(path: str, body=None):
    """Send one request to the first PD that answers it."""
    data = None if body is None else json.dumps(body).encode()
    error: Exception | None = None
    for pd in PD_NODES:
        try:
            request = urllib.request.Request(f"http://{pd}/pd/api/v1/{path}", data=data)
            with urllib.request.urlopen(request, timeout=IO_TIMEOUT) as response:
                text = response.read()
                try:
                    return json.loads(text or b"null")
                except ValueError:
                    return text.decode(errors="replace")
        except Exception as exc:
            error = exc
    raise error


class _Done(Exception):
    def __init__(self, outcome: Outcome, connection_error: bool, lock_wait_timeout: bool) -> None:
        self.outcome = outcome
        self.connection_error = connection_error
        self.lock_wait_timeout = lock_wait_timeout


class Machine(hegel.StateMachine):
    def __init__(self, bank: Bank, background) -> None:
        self.bank = bank
        self.background_written, self.replicas_moved = background
        self._last_stats = time.monotonic()

    @hegel.rule(groups=["bank"], weight=20)
    def transfer(self, tc: hegel.TestCase) -> None:
        last = len(NODES) - 1
        node = NODES[tc.draw(gs.integers(min_value=0, max_value=last))]
        retry_node = NODES[tc.draw(gs.integers(min_value=0, max_value=last))]
        source = account_id(tc.draw(gs.integers(min_value=0, max_value=ACCOUNTS - 1)))
        dest = account_id(tc.draw(gs.integers(min_value=0, max_value=ACCOUNTS - 1)))
        if tc.draw(gs.integers(min_value=0, max_value=99)) < HOT_PERCENT:
            if tc.draw(gs.booleans()):
                source = HOT_ACCOUNT
            else:
                dest = HOT_ACCOUNT
        amount = tc.draw(gs.integers(min_value=0, max_value=MAX_AMOUNT))
        optimistic = tc.draw(gs.booleans())

        self._stats()
        bank = self.bank
        outcome, conn_error, lock_wait = bank.transfer(
            node, source=source, dest=dest, amount=amount, optimistic=optimistic
        )
        first = outcome
        # One retry, as a real client would, and only when the first attempt
        # cannot have committed.
        if first is Outcome.ABORTED:
            outcome, _, _ = bank.transfer(retry_node, source=source, dest=dest, amount=amount, optimistic=optimistic)

        details = {"node": node[0], "retry_node": retry_node[0], "optimistic": optimistic, "outcome": outcome.value}
        sometimes(outcome is Outcome.COMMITTED and optimistic, "an optimistic transfer commits", details)
        sometimes(outcome is Outcome.COMMITTED and not optimistic, "a pessimistic transfer commits", details)
        sometimes(outcome is Outcome.INSUFFICIENT_FUNDS, "a transfer is rejected for insufficient funds", details)
        sometimes(outcome is Outcome.CONFLICT, "a transfer loses a write conflict at commit", details)
        sometimes(first is Outcome.ABORTED and not conn_error, "a transfer fails before commit on a server error", details)
        sometimes(lock_wait, "a transfer times out waiting for another transaction's lock", details)
        sometimes(
            outcome is Outcome.COMMITTED
            and HOT_ACCOUNT in (source, dest)
            and time.monotonic() - bank.last_hot_split < SPLIT_NEAR_SECONDS,
            "a transfer on the hot account commits within a second of its region splitting",
            details,
        )
        # These need faults, so they stay unmet in the local loop.
        sometimes(outcome is Outcome.UNKNOWN, "a commit has an unknown outcome", details)
        sometimes(
            first is Outcome.ABORTED and conn_error and outcome is Outcome.COMMITTED,
            "a transfer commits on retry after a connection error",
            details,
        )

    @hegel.rule(groups=["bank"], weight=4)
    def read_hot(self, tc: hegel.TestCase) -> None:
        self.bank.read(NODES[tc.draw(gs.integers(min_value=0, max_value=len(NODES) - 1))], HOT_ACCOUNT)

    @hegel.rule(groups=["bank"], weight=1)
    def split(self, tc: hegel.TestCase) -> None:
        """Split a region under the workload, half of the time the hot
        account's own region."""
        node = NODES[tc.draw(gs.integers(min_value=0, max_value=len(NODES) - 1))]
        hot = tc.draw(gs.booleans())
        account = HOT_ACCOUNT if hot else account_id(tc.draw(gs.integers(min_value=0, max_value=ACCOUNTS - 1)))
        offset = tc.draw(gs.integers(min_value=1, max_value=STRIDE // 2 - 1))
        key = account + offset if tc.draw(gs.booleans()) else account - offset
        done = self.bank.split(node, key, hot)
        sometimes(done and hot, "the hot account's region is split under the workload", {"key": key})
        sometimes(done and not hot, "another account's region is split under the workload", {"key": key})

    @hegel.rule(groups=["bank"], weight=1)
    def verify(self, tc: hegel.TestCase) -> None:
        self.bank.verify(NODES[tc.draw(gs.integers(min_value=0, max_value=len(NODES) - 1))])

    def _stats(self) -> None:
        now = time.monotonic()
        if now - self._last_stats < 30:
            return
        self._last_stats = now
        print(
            f"attempted={self.bank.attempted} committed={self.bank.committed} splits={self.bank.splits} "
            f"background_writes={self.background_written.value} moves_requested={self.replicas_moved.value} "
            f"outcomes={self.bank.outcomes}",
            flush=True,
        )


def background_writer(seed: int, written) -> None:
    """Rewrite or read the pad of a few contended accounts, one autocommit
    statement each. Balances and opCount are untouched, so the bank checks do
    not see these writes."""
    rng = random.Random(seed)
    node = NODES[seed % len(NODES)]
    reader = seed % 4 == 3
    first = max(0, ACCOUNTS // 2 - BACKGROUND_ROWS // 2)
    db = None
    count = 0
    while True:
        account = account_id(first + rng.randrange(min(BACKGROUND_ROWS, ACCOUNTS)))
        try:
            if db is None:
                db = connect(node)
            with db.cursor() as cur:
                if reader:
                    cur.execute("SELECT pad FROM accounts WHERE account_id = %s", (account,))
                    cur.fetchone()
                    continue
                cur.execute("UPDATE accounts SET pad = %s WHERE account_id = %s", (rng.randbytes(PAD_BYTES), account))
            count += 1
            if count == 100:
                with written.get_lock():
                    written.value += count
                count = 0
        except Exception:
            with contextlib.suppress(Exception):
                db.close()
            db = None
            time.sleep(0.1)


def background_process(index: int, written) -> None:
    threads = [
        threading.Thread(target=background_writer, args=(index * BACKGROUND_THREADS + i, written), daemon=True)
        for i in range(BACKGROUND_THREADS)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def replica_mover(seed: int, moved) -> None:
    """Move a random follower replica to a store that has no replica of that
    region, over and over."""
    rng = random.Random(seed)
    regions: list = []
    stores: list[int] = []
    refreshed = 0.0
    while True:
        try:
            if time.monotonic() - refreshed > 5:
                stores = [s["store"]["id"] for s in pd_request("stores")["stores"]]
                regions = pd_request("regions")["regions"]
                refreshed = time.monotonic()
            region = rng.choice(regions)
            holders = {p["store_id"] for p in region["peers"]}
            followers = sorted(holders - {region["leader"]["store_id"]})
            targets = sorted(set(stores) - holders)
            if not followers or not targets:
                continue
            pd_request(
                "operators",
                {
                    "name": "transfer-peer",
                    "region_id": region["id"],
                    "from_store_id": rng.choice(followers),
                    "to_store_id": rng.choice(targets),
                },
            )
            with moved.get_lock():
                moved.value += 1
        except Exception:
            time.sleep(0.01)


def mover_process(moved) -> None:
    threads = [threading.Thread(target=replica_mover, args=(i, moved), daemon=True) for i in range(MOVER_THREADS)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()


def start_background_writers():
    written = multiprocessing.Value("q", 0)
    moved = multiprocessing.Value("q", 0)
    for index in range(BACKGROUND_PROCESSES):
        multiprocessing.Process(target=background_process, args=(index, written), daemon=True).start()
    if MOVER_THREADS > 0:
        multiprocessing.Process(target=mover_process, args=(moved,), daemon=True).start()
    return written, moved


def retry(what: str, fn):
    """Call ``fn`` until it succeeds, printing the failure whenever it changes."""
    last = None
    while True:
        try:
            return fn()
        except Exception as exc:
            msg = f"waiting for {what}: {type(exc).__name__}: {exc}"
            if msg != last:
                print(msg, flush=True)
                last = msg
            time.sleep(0.5)


def run_sql(node, statements: list[str], database: str | None = "bank"):
    db = connect(node, database)
    try:
        with db.cursor() as cur:
            for statement in statements:
                cur.execute(statement)
            return cur.fetchall()
    finally:
        db.close()


def schedule_region_moves() -> None:
    """Have PD keep moving follower replicas between stores, so snapshots are
    generated and ingested all the time."""
    if "shuffle-region-scheduler" not in pd_request("schedulers"):
        pd_request("schedulers", {"name": "shuffle-region-scheduler"})
    pd_request("scheduler-config/shuffle-region-scheduler/roles", ["follower"])
    for kind in ("add-peer", "remove-peer"):
        pd_request("stores/limit", {"rate": STORE_LIMIT, "type": kind})


def startup() -> None:
    for node in NODES:
        retry(f"{node[0]} to answer", lambda node=node: run_sql(node, ["SELECT 1"], database=None))
    retry(
        "the schema",
        lambda: run_sql(
            NODES[0],
            [
                "CREATE DATABASE IF NOT EXISTS bank",
                "CREATE TABLE IF NOT EXISTS bank.accounts (account_id INT PRIMARY KEY, "
                "balance BIGINT NOT NULL, opCount BIGINT NOT NULL, pad VARBINARY(4096) NOT NULL, "
                "KEY sums (balance, opCount))",
            ],
            database=None,
        ),
    )
    retry(
        "the pre-split",
        lambda: run_sql(
            NODES[0],
            [
                "SET tidb_wait_split_region_finish = 0",
                f"SPLIT TABLE accounts BETWEEN (0) AND ({ACCOUNTS * STRIDE}) REGIONS {ACCOUNTS}",
            ],
        ),
    )
    starts = iter(range(0, ACCOUNTS, LOAD_BATCH))
    starts_lock = threading.Lock()

    def load(node) -> None:
        while True:
            with starts_lock:
                start = next(starts, None)
            if start is None:
                return
            rows = ", ".join(
                f"({account_id(account)}, {INITIAL_BALANCE}, 0, RANDOM_BYTES({PAD_BYTES}))"
                for account in range(start, min(start + LOAD_BATCH, ACCOUNTS))
            )
            statement = f"INSERT IGNORE INTO accounts (account_id, balance, opCount, pad) VALUES {rows}"
            retry(f"accounts from {start}", lambda: run_sql(node, [statement]))
            if start % (100 * LOAD_BATCH) == 0:
                print(f"loading accounts: {start} of {ACCOUNTS}", flush=True)

    loaders = [threading.Thread(target=load, args=(NODES[i % len(NODES)],)) for i in range(LOAD_WORKERS)]
    for loader in loaders:
        loader.start()
    for loader in loaders:
        loader.join()

    def serves(node) -> None:
        ((count, total),) = run_sql(node, [f"{SUMS} COUNT(*), SUM(balance) FROM accounts"])
        if count != ACCOUNTS or int(total) != TOTAL:
            raise RuntimeError(f"{node[0]} sees {count} accounts with total {total}")

    for node in NODES:
        retry(f"{node[0]} to serve the accounts table", lambda node=node: serves(node))

    retry("PD scheduling", schedule_region_moves)

    setup_complete({"nodes": [n[0] for n in NODES], "accounts": ACCOUNTS, "total": TOTAL})
    print("setup complete, waiting for /workload-active", flush=True)
    while not os.path.exists(WORKLOAD_ACTIVE):
        time.sleep(0.1)
    reachable("the workload starts", {"accounts": ACCOUNTS, "total": TOTAL})
    print("workload starts", flush=True)


@hegel.main(phases=[hegel.Phase.generate])
def workload(tc: hegel.TestCase) -> None:
    machine = Machine(Bank(), start_background_writers())
    hegel.run_state_machine(tc, machine, steps=2**63 - 1, min_concurrency=WORKERS // 4, max_concurrency=WORKERS)


if __name__ == "__main__":
    startup()
    workload()
