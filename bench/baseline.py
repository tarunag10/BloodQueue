#!/usr/bin/env python3
"""Same-algorithm Python baseline for the BloodQueue engine benchmark.

heapq scheduler + dict job table, implementing the same operations as `bloodqueue bench`:
n enqueue, then n (reserve + ack) cycles on one queue. JSON lines have the same keys as the
Blood binary (no WAL bytes are written here; Blood additionally frames + CRC32s every record).

Run: python3 bench/baseline.py [n]
"""
import heapq
import json
import sys
import time

READY, RESERVED, DELAYED, DONE, DEAD = "ready", "reserved", "delayed", "done", "dead"


class Queue:
    def __init__(self):
        self.jobs = {}
        self.ready = []  # heap of (prio desc, run_at, id) -> id
        self.delayed = []  # heap of (run_at, id)
        self.next_id = 1
        self.enqueued = 0
        self.acked = 0

    def enqueue(self, queue, payload, prio, run_at, max_attempts, now):
        jid = self.next_id
        self.next_id += 1
        self.jobs[jid] = {
            "id": jid, "queue": queue, "payload": payload, "priority": prio,
            "run_at_ms": run_at, "attempts": 0, "max_attempts": max_attempts,
            "lease_until_ms": 0, "state": READY if run_at <= now else DELAYED,
            "worker": "", "result": "", "created_ms": now,
        }
        if run_at <= now:
            heapq.heappush(self.ready, (-prio, run_at, jid))
        else:
            heapq.heappush(self.delayed, (run_at, jid))
        self.enqueued += 1
        return jid

    def reserve(self, queue, worker, lease_ms, now):
        while self.delayed and self.delayed[0][0] <= now:
            _, jid = heapq.heappop(self.delayed)
            j = self.jobs.get(jid)
            if j is not None and j["state"] == DELAYED:
                j["state"] = READY
                heapq.heappush(self.ready, (-j["priority"], j["run_at_ms"], jid))
        while self.ready:
            _, _, jid = heapq.heappop(self.ready)
            j = self.jobs[jid]
            if j["state"] == READY:
                j["state"] = RESERVED
                j["worker"] = worker
                j["lease_until_ms"] = now + lease_ms
                return j
        return None

    def ack(self, jid, result, now):
        j = self.jobs[jid]
        if j["state"] != RESERVED:
            return False
        j["state"] = DONE
        j["result"] = result
        self.acked += 1
        return True


def pct(sorted_lats, p):
    if not sorted_lats:
        return 0
    i = (len(sorted_lats) * p) // 100
    return sorted_lats[min(i, len(sorted_lats) - 1)]


def main():
    n = int(sys.argv[1]) if len(sys.argv) > 1 else 200000
    now = 1000000
    q = Queue()
    t0 = time.perf_counter_ns()
    for i in range(n):
        q.enqueue("default", f"job-{i}", 0, now, 3, now)
    t1 = time.perf_counter_ns()
    lats = []
    for _ in range(n):
        a = time.perf_counter_ns()
        j = q.reserve("default", "w1", 30000, now)
        if j is not None:
            q.ack(j["id"], "ok", now)
        b = time.perf_counter_ns()
        lats.append(b - a)
    t2 = time.perf_counter_ns()
    lats.sort()
    total = t2 - t0
    ops = n * 3
    print(json.dumps({
        "n": n,
        "ops": ops,
        "enqueue_ns": t1 - t0,
        "reserve_ack_ns": t2 - t1,
        "total_ns": total,
        "ops_per_sec": (ops * 1_000_000_000) // total if total else 0,
        "p50_ns": pct(lats, 50),
        "p99_ns": pct(lats, 99),
        "max_ns": lats[-1] if lats else 0,
        "done": q.acked,
        "enqueued": q.enqueued,
        "baseline": "python-heapq-dict",
    }))


if __name__ == "__main__":
    main()
