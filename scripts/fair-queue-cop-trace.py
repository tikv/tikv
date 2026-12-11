# Copyright 2026 TiKV Project Authors. Licensed under Apache-2.0.
"""Join baseline autocommit TiDB slow queries with sampled unary Cop dispatches."""
import argparse
import bisect
import collections
import datetime as dt
import gzip
import json
import re
import sys

PREFIX = "fair queue trace "
TEXT_FIELD = re.compile(r'\[(\w+)=("(?:\\.|[^"\\])*"|[^\]]*)\]')
SLOW_FIELD = re.compile(
    r"(?:^# | )(Txn_start_ts|Conn_ID|Query_time|Resource_group|Digest|Num_cop_tasks|"
    r"Cop_proc_addr|Cop_wait_addr|Exec_retry_count): (\S+)"
)


def lines(path):
    opener = gzip.open if path.endswith(".gz") else open
    with opener(path, "rt", encoding="utf-8", errors="replace") as stream:
        yield from stream


def timestamp(s):
    value = dt.datetime.fromisoformat(s.replace("Z", "+00:00"))
    if value.tzinfo is None:
        raise ValueError("use a timestamp with a time zone")
    return value


def slow_rows(path):
    row = {}
    for line in lines(path):
        if line.startswith("# Time: "):
            if row:
                yield row
            row = {"time": line[8:].strip()}
        elif row and line.startswith("# "):
            row.update(SLOW_FIELD.findall(line))
    if row:
        yield row


def trace_rows(path):
    for line in lines(path):
        if PREFIX not in line:
            continue
        if line.lstrip().startswith("{"):
            row = json.loads(line)
            message = row.get("message", "")
        else:
            m = re.search(r'\["(fair queue trace (?:poll|cop|gap|enabled))"\]', line)
            if not m:
                continue
            message = m[1]
            row = {k: json.loads(v) if v.startswith('"') else v
                   for k, v in TEXT_FIELD.findall(line)}
        if message.startswith(PREFIX):
            yield message[len(PREFIX):], row


def number(row, key):
    value = row.get(key)
    return 0 if value in (None, "", "None", "null") else int(value)


def load_pools(paths):
    polls = collections.defaultdict(list)
    cops = collections.defaultdict(list)
    gaps = collections.Counter()
    enabled = set()
    for path in paths:
        for kind, row in trace_rows(path):
            pool = number(row, "pool")
            if kind == "poll":
                polls[pool].append({
                    "record": number(row, "record"), "rg": row["rg"], "worker": row["worker"],
                    "priority": number(row, "priority"), "level": number(row, "level"),
                    "kind": row["kind"], **{k: number(row, k) for k in
                    ("ready_ns", "claim_ns", "poll_start_ns", "poll_wall_ns", "poll_cpu_ns")},
                })
            elif kind == "cop":
                cops[(number(row, "read_ts"), row["rg"])].append(row)
            elif kind == "gap":
                gaps[pool] += number(row, "dropped")
            elif kind == "enabled":
                enabled.add(pool)
    by_record = collections.defaultdict(list)
    times = {}
    for pool, rows in polls.items():
        rows.sort(key=lambda p: p["claim_ns"])
        times[pool] = [p["claim_ns"] for p in rows]
        for p in rows:
            by_record[pool, p["record"]].append(p)
    return cops, polls, by_record, times, gaps, enabled


def cop_report(c, polls, by_record, times, gaps):
    pool, record = number(c, "pool"), number(c, "record")
    waits = []
    for dispatch in by_record[pool, record]:
        ready, claim = dispatch["ready_ns"], dispatch["claim_ns"]
        peers = []
        if 0 < ready <= claim:
            lo, hi = (bisect.bisect_left(times[pool], t) for t in (ready, claim))
            peers = [p for p in polls[pool][lo:hi] if p["record"] != record]
        waits.append({**dispatch, "ready_wait_ns": claim - ready if 0 < ready <= claim else None,
                      "earlier_dispatches": peers})
    return {k: c.get(k) for k in ("pool", "store", "region", "record", "conn_id", "stmt_id",
            "source_ts", "cop_ns", "snapshot_wait_ns", "process_ns", "cache_hit", "handler_ok")} | {
            "pool_dropped_events": gaps[pool], "dispatches": waits}


def main():
    ap = argparse.ArgumentParser(description=__doc__)
    ap.add_argument("--slow", nargs="+", required=True, help="TiDB slow log(s), optionally .gz")
    ap.add_argument("--tikv", nargs="+", required=True, help="TiKV text or JSON log(s), optionally .gz")
    ap.add_argument("--rg-prefix", default="rg_victim", help="sampled Quiet RG name prefix")
    ap.add_argument("--start", required=True, type=timestamp)
    ap.add_argument("--end", required=True, type=timestamp)
    args = ap.parse_args()
    if args.start >= args.end:
        ap.error("--start must precede --end")
    cops, polls, by_record, times, gaps, enabled = load_pools(args.tikv)
    matched = collections.defaultdict(list)
    eligible = 0
    for path in args.slow:
        for s in slow_rows(path):
            key = int(s.get("Txn_start_ts", "0")), s.get("Resource_group", "")
            duration = float(s.get("Query_time", "0"))
            end = timestamp(s["time"])
            if (duration <= .008 or not key[1].startswith(args.rg_prefix)
                    or end - dt.timedelta(seconds=duration) < args.start or end >= args.end):
                continue
            eligible += 1
            if key in cops:
                matched[key].append(s)
    reported = ambiguous = 0
    for key, rows in matched.items():
        for s in rows:
            connection = int(s.get("Conn_ID", "0"))
            def compatible(c):
                cid = number(c, "conn_id")
                return not cid or not connection or cid == connection
            candidates = [c for c in cops[key] if compatible(c)]
            if not candidates:
                continue
            if any(sum(not number(c, "conn_id") or not int(r.get("Conn_ID", 0))
                       or number(c, "conn_id") == int(r["Conn_ID"]) for r in rows) > 1
                   for c in candidates):
                ambiguous += 1
                continue
            candidates.sort(key=lambda c: number(c, "cop_ns"), reverse=True)
            reports = [cop_report(c, polls, by_record, times, gaps) for c in candidates]
            unique = (s.get("Num_cop_tasks") == "1" and len(reports) == 1
                      and not int(s.get("Exec_retry_count", 0)) and reports[0]["dispatches"]
                      and not reports[0]["pool_dropped_events"]
                      and str(reports[0]["handler_ok"]).lower() == "true")
            print(json.dumps({"sql": s, "attribution": "single_cop" if unique else "candidates_by_cop_lifetime",
                              "cops": reports}))
            reported += 1
    print(f"baseline quiet SQL >8 ms: {eligible}, joined: {reported}, ambiguous: {ambiguous}, "
          f"pools with enable marker: {len(enabled)}, dropped events: {sum(gaps.values())}", file=sys.stderr)
    return 0 if reported else 1


if __name__ == "__main__":
    sys.exit(main())
