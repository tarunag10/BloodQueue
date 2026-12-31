#!/usr/bin/env python3
"""BloodQueue benchmark: Blood engine vs a same-algorithm Python heapq+dict queue, and the
durable Blood file store vs a SQLite WAL queue on the same workload.

Usage (from the repo root, after `blood build bloodqueue.main -o app`):
    python3 bench/bench.py [--runs 3] [--n 200000] [--durable-n 20000] [--data-dir /dev/shm/bq-bench]

Prints a markdown table of medians and writes bench/results.json (host, commands, raw runs,
medians, speedups and honest "Blood loses" markers).

Durability: the durable workload appends one WAL record and fsyncs (SyncMode.Stable) per
operation; SQLite runs journal_mode=WAL, synchronous=FULL (autocommit = one fsync per statement).
The data directory defaults to /dev/shm when it exists (tmpfs: fsync costs ~8 us there, so the
row measures queue/WAL overhead rather than the disk's fsync latency); pass --data-dir to put it
on a real disk.
"""
import argparse
import json
import os
import platform
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def cpu_model():
    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8") as f:
            for line in f:
                if line.startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return platform.processor() or "unknown"


def run_json(cmd):
    p = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True)
    if p.returncode != 0:
        raise SystemExit(f"command failed ({p.returncode}): {' '.join(cmd)}\n{p.stderr}\n{p.stdout}")
    line = p.stdout.strip().splitlines()[-1]
    try:
        return json.loads(line)
    except json.JSONDecodeError as e:
        raise SystemExit(f"bad JSON from {' '.join(cmd)}: {e}\n{line}")


def check_pure(res, n):
    assert res["n"] == n, (res["n"], n)
    assert res["ops"] == n * 3, res["ops"]
    assert res["done"] == n, (res["done"], n)


def check_durable(res, n):
    assert res["n"] == n, (res["n"], n)
    assert res["served"] == n, (res["served"], n)


def median(runs, key):
    return statistics.median(r[key] for r in runs)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--runs", type=int, default=3)
    ap.add_argument("--n", type=int, default=200000)
    ap.add_argument("--durable-n", type=int, default=20000)
    ap.add_argument("--blood", default=os.path.join(ROOT, "app"))
    ap.add_argument("--data-dir", default="/dev/shm/bq-bench" if os.path.isdir("/dev/shm") else os.path.join(ROOT, "bench", "tmp"))
    args = ap.parse_args()
    n, dn, runs = args.n, args.durable_n, args.runs
    py = sys.executable

    blood_pure_cmd = [args.blood, "bench", str(n)]
    py_pure_cmd = [py, os.path.join(ROOT, "bench", "baseline.py"), str(n)]
    blood_dur_cmd = [args.blood, "bench-durable", str(dn), "--data", os.path.join(args.data_dir, "blood")]
    blood_nofsync_cmd = [args.blood, "bench-durable", str(dn), "--data", os.path.join(args.data_dir, "blood-nofsync"), "--no-fsync"]
    sql_cmd = [py, os.path.join(ROOT, "bench", "sqlite_baseline.py"), str(dn), "--data", os.path.join(args.data_dir, "sqlite")]

    os.makedirs(args.data_dir, exist_ok=True)

    blood_pure, py_pure, blood_dur, blood_nofsync, sql = [], [], [], [], []
    for i in range(runs):
        r = run_json(blood_pure_cmd)
        check_pure(r, n)
        blood_pure.append(r)
        r = run_json(py_pure_cmd)
        check_pure(r, n)
        py_pure.append(r)
        r = run_json(blood_dur_cmd)
        check_durable(r, dn)
        assert r["durable"] is True
        assert r["flushes"] >= dn * 3, r["flushes"]
        blood_dur.append(r)
        r = run_json(blood_nofsync_cmd)
        check_durable(r, dn)
        blood_nofsync.append(r)
        r = run_json(sql_cmd)
        check_durable(r, dn)
        sql.append(r)

    def ops_row(blood_runs, other_runs):
        b_ops = median(blood_runs, "ops_per_sec")
        o_ops = median(other_runs, "ops_per_sec")
        b_ms = median(blood_runs, "total_ns") / 1e6
        o_ms = median(other_runs, "total_ns") / 1e6
        return b_ops, o_ops, b_ms, o_ms, (b_ops / o_ops if o_ops else float("inf"))

    bp_ops, pp_ops, bp_ms, pp_ms, pure_speed = ops_row(blood_pure, py_pure)
    bd_ops, sd_ops, bd_ms, sd_ms, dur_speed = ops_row(blood_dur, sql)
    bn_ops, _, bn_ms, _, nofsync_speed = ops_row(blood_nofsync, sql)

    rows = [
        (f"pure engine: {n} enqueue + {n} reserve+ack (3n ops, in-process, WAL framing in Blood)",
         bp_ops, pp_ops, bp_ms, pp_ms, pure_speed),
        (f"durable: {dn} jobs = {dn * 3} ops, WAL append + fsync per record vs SQLite WAL FULL",
         bd_ops, sd_ops, bd_ms, sd_ms, dur_speed),
        (f"durable (no fsync): {dn} jobs = {dn * 3} ops, WAL append per record vs SQLite WAL FULL",
         bn_ops, sd_ops, bn_ms, sd_ms, nofsync_speed),
    ]

    lines = []
    lines.append(f"Host: {cpu_model()} · {os.cpu_count()} CPUs · {platform.system()} {platform.release()} · Python {platform.python_version()}")
    lines.append(f"Data dir: {args.data_dir} (fsync per record; {'tmpfs' if args.data_dir.startswith('/dev/shm') else 'disk'})")
    lines.append("")
    lines.append("| workload | Blood ops/s | Python ops/s | Blood ms | Python ms | speedup (ops/s) |")
    lines.append("|---|---:|---:|---:|---:|---:|")
    for name, b_ops, o_ops, b_ms, o_ms, sp in rows:
        mark = " (Blood loses)" if sp < 1.0 else ""
        lines.append(f"| {name} | {b_ops:,.0f} | {o_ops:,.0f} | {b_ms:.1f} | {o_ms:.1f} | {sp:.2f}x{mark} |")
    lines.append("")
    lines.append(f"Pure engine latency per (reserve+ack) cycle: Blood p50 {median(blood_pure, 'p50_ns'):,.0f} ns / p99 {median(blood_pure, 'p99_ns'):,.0f} ns; "
                 f"Python p50 {median(py_pure, 'p50_ns'):,.0f} ns / p99 {median(py_pure, 'p99_ns'):,.0f} ns.")
    lines.append(f"Blood pure replay of the whole {n}-job WAL: {median(blood_pure, 'replay_ns') / 1e6:.1f} ms; snapshot encode: {median(blood_pure, 'snapshot_ns') / 1e6:.1f} ms "
                 f"({median(blood_pure, 'snap_bytes'):,.0f} bytes); WAL: {median(blood_pure, 'log_bytes'):,.0f} bytes.")
    lines.append(f"Medians of {runs} runs. Raw runs and machine info are in bench/results.json.")
    print("\n".join(lines))

    results = {
        "generated_at": time.strftime("%Y-%m-%dT%H:%M:%S%z"),
        "host": {
            "cpu_model": cpu_model(),
            "nproc": os.cpu_count(),
            "os": platform.platform(),
            "python": platform.python_version(),
            "data_fs": "tmpfs (/dev/shm)" if args.data_dir.startswith("/dev/shm") else "disk",
        },
        "methodology": {
            "runs": runs,
            "pure_n": n,
            "durable_n": dn,
            "pure_blood_command": " ".join(blood_pure_cmd),
            "pure_python_command": " ".join(py_pure_cmd),
            "durable_blood_command": " ".join(blood_dur_cmd),
            "durable_blood_nofsync_command": " ".join(blood_nofsync_cmd),
            "durable_sqlite_command": " ".join(sql_cmd),
            "pure_python_baseline": "bench/baseline.py: heapq scheduler + dict job table, same operations, no WAL (Blood frames+CRC32s every record)",
            "durable_sqlite_baseline": "bench/sqlite_baseline.py: sqlite3 WAL, synchronous=FULL (one fsync per statement), indexed SELECT + UPDATE reserve + UPDATE ack",
            "units": "ops/s and milliseconds; speedup = blood_ops_per_sec / other_ops_per_sec",
            "data_dir": args.data_dir,
        },
        "medians": {
            "pure": {
                "blood_ops_per_sec": bp_ops, "python_ops_per_sec": pp_ops,
                "blood_ms": bp_ms, "python_ms": pp_ms, "speedup": pure_speed,
                "blood_p50_ns": median(blood_pure, "p50_ns"), "blood_p99_ns": median(blood_pure, "p99_ns"),
                "python_p50_ns": median(py_pure, "p50_ns"), "python_p99_ns": median(py_pure, "p99_ns"),
                "blood_replay_ms": median(blood_pure, "replay_ns") / 1e6,
                "blood_snapshot_ms": median(blood_pure, "snapshot_ns") / 1e6,
                "blood_log_bytes": median(blood_pure, "log_bytes"),
                "blood_snap_bytes": median(blood_pure, "snap_bytes"),
            },
            "durable": {
                "blood_ops_per_sec": bd_ops, "sqlite_ops_per_sec": sd_ops,
                "blood_ms": bd_ms, "sqlite_ms": sd_ms, "speedup": dur_speed,
                "blood_flushes": median(blood_dur, "flushes"),
                "sqlite_flushes": median(sql, "flushes"),
                "blood_nofsync_ops_per_sec": bn_ops, "blood_nofsync_ms": bn_ms, "nofsync_speedup": nofsync_speed,
            },
        },
        "raw": {
            "pure_blood": blood_pure, "pure_python": py_pure,
            "durable_blood": blood_dur, "durable_blood_nofsync": blood_nofsync, "durable_sqlite": sql,
        },
    }
    out_path = os.path.join(ROOT, "bench", "results.json")
    with open(out_path, "w", encoding="utf-8") as f:
        json.dump(results, f, indent=2)
        f.write("\n")
    print(f"wrote {out_path}", file=sys.stderr)


if __name__ == "__main__":
    main()
