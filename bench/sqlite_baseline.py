#!/usr/bin/env python3
"""SQLite durable queue baseline: same workload as `bloodqueue bench-durable`.

Workload: n jobs enqueued (INSERT + COMMIT), then n cycles of reserve (SELECT best ready +
UPDATE reserved + COMMIT) and ack (UPDATE done + COMMIT). SQLite runs in WAL mode with
`PRAGMA synchronous=FULL`, i.e. one fsync per commit -- the same durability contract as the
Blood store, which appends and fsyncs one WAL record per operation.

Run: python3 bench/sqlite_baseline.py [n] [--data DIR]
Prints one JSON line with the same keys as `bloodqueue bench-durable`.
"""
import json
import os
import sqlite3
import sys

READY, RESERVED, DONE = "ready", "reserved", "done"

SCHEMA = """
CREATE TABLE IF NOT EXISTS jobs (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  queue TEXT NOT NULL,
  payload TEXT NOT NULL,
  priority INTEGER NOT NULL,
  run_at_ms INTEGER NOT NULL,
  attempts INTEGER NOT NULL DEFAULT 0,
  max_attempts INTEGER NOT NULL,
  lease_until_ms INTEGER NOT NULL DEFAULT 0,
  state TEXT NOT NULL,
  worker TEXT NOT NULL DEFAULT '',
  result TEXT NOT NULL DEFAULT '',
  created_ms INTEGER NOT NULL
);
CREATE INDEX IF NOT EXISTS jobs_ready ON jobs(state, queue, priority DESC, run_at_ms, id);
"""


def main():
    args = sys.argv[1:]
    n = 20000
    if args and not args[0].startswith("--"):
        n = int(args[0])
    data_dir = "bench/tmp/sqlite"
    for i, a in enumerate(args):
        if a == "--data" and i + 1 < len(args):
            data_dir = args[i + 1]
    os.makedirs(data_dir, exist_ok=True)
    path = os.path.join(data_dir, "queue.db")
    for suffix in ("", "-wal", "-shm"):
        try:
            os.remove(path + suffix)
        except OSError:
            pass
    # autocommit: every statement is its own durable transaction (one fsync with synchronous=FULL)
    conn = sqlite3.connect(path, isolation_level=None)
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.executescript(SCHEMA)
    now = 1000000
    cur = conn.cursor()
    commits = 0
    t0 = __import__("time").perf_counter_ns()
    for i in range(n):
        cur.execute(
            "INSERT INTO jobs(queue,payload,priority,run_at_ms,attempts,max_attempts,state,worker,result,created_ms)"
            " VALUES(?,?,?,?,0,3,?,'','',?)",
            ("default", f"job-{i}", 0, now, READY, now),
        )
        commits += 1
    t1 = __import__("time").perf_counter_ns()
    done = 0
    for _ in range(n):
        row = cur.execute(
            "SELECT id FROM jobs WHERE state=? AND queue=? ORDER BY priority DESC, run_at_ms ASC, id ASC LIMIT 1",
            (READY, "default"),
        ).fetchone()
        if row is None:
            break
        jid = row[0]
        cur.execute("UPDATE jobs SET state=?, worker=?, lease_until_ms=? WHERE id=?", (RESERVED, "w1", now + 30000, jid))
        commits += 1
        cur.execute("UPDATE jobs SET state=?, result=? WHERE id=?", (DONE, "ok", jid))
        commits += 1
        done += 1
    t2 = __import__("time").perf_counter_ns()
    size = 0
    for suffix in ("", "-wal"):
        try:
            size += os.path.getsize(path + suffix)
        except OSError:
            pass
    conn.close()
    total = t2 - t0
    ops = n * 3
    print(json.dumps({
        "n": n,
        "ops": ops,
        "durable": True,
        "enqueue_ns": t1 - t0,
        "reserve_ack_ns": t2 - t1,
        "total_ns": total,
        "ops_per_sec": (ops * 1_000_000_000) // total if total else 0,
        "flushes": commits,
        "bytes_written": size,
        "served": done,
        "baseline": "sqlite3-wal-synchronous-full",
    }))


if __name__ == "__main__":
    main()
