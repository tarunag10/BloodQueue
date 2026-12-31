# BloodQueue architecture

## 1. Pure engine (`engine.blood`, `queue.blood`, `wal.blood`)

`QueueState` is a plain value with no effects:

- `jobs: std.Map<u64, Job>` — the job table keyed by id (ids are monotonic from 1).
- `ready: Vec<ReadyEntry>` — an explicit binary heap of `(priority desc, run_at_ms asc, id asc)`
  with the key inlined in each entry, so sifting compares integers and never looks a job up.
- `delayed: Vec<DelayEntry>` — an explicit binary heap of `(run_at_ms asc, id asc)`.
- `reserved: Vec<u64>` — ids that were leased (a lazy list: entries are validated against
  `job.state == Reserved` and removed by `apply_*` when the job leaves Reserved).
- `qnames: Vec<QCounts>` + `qindex: std.Map<str, u64>` — per-queue state counts
  (`c[state_to_u8(state)-1]`) and the cached oldest-ready pointer.
- `counters` — enqueued / reserved / acked / failed / dead / reaped / retried / promoted.
- `next_id`, `seq` (records applied), `log: Vec<u8>` (framed WAL bytes not yet snapshotted).

### One mutation path

Every live operation encodes a WAL record, appends it to `log`, and applies it through
`apply_record(kind, payload)`. `replay(bytes)` scans records and calls the same `apply_record`.
This is what makes "replay == live" a structural property rather than a hope: there is only one
piece of code that mutates `QueueState`.

- `q_enqueue` validates bounds, computes `id`/`run_at`, encodes `Enqueue`, applies.
- `q_reserve` first promotes due delayed jobs (`q_promote_due`, one `Promote` record each), then
  encodes a `Reserve` record with a placeholder id, applies it (which *is* the selection: the apply
  function pops the best live ready entry, discarding stale heap tops and scanning for another
  queue's best entry when the queue filter excludes the top), patches the real id into the record
  payload and frames it. Replay re-runs the same selection, so the heaps evolve identically.
- `q_ack`/`q_fail`/`q_retry_dead` encode `Ack`/`Fail`/`Dead`/`Retry`; `q_fail` dead-letters on
  `attempts + 1 >= max_attempts` (`Dead`), otherwise schedules `now + retry_backoff(attempts+1, id)`.
- `q_reap` walks `reserved` for jobs whose `lease_until_ms <= now`; expired jobs become `Requeue`
  (Ready, attempts+1) or `Dead` when attempts reach `max_attempts`.

Attempts increment on fail and on lease expiry, not on reserve, so `max_attempts = 3` means three
deliveries. `retry_backoff(attempt, id) = min(60_000, 100 << min(attempt, 10)) + jitter(id)`,
jitter = `((id % 1_000_000) * 2654435761) % 50` ms.

### Heaps and lazy deletion

Heaps carry keys inline. An entry is "live" when the job still exists in the state the entry
describes (`Ready` with the same priority/run_at, or `Delayed` with the same run_at).
`ready_remove_for(queue)` and `delay_top_live()` discard stale tops on the way. Because reserve pops
the entry, and promotion/requeue/retry push fresh entries when a job re-enters a heap, live entries
are unique; stale entries only remain for jobs that left Ready/Delayed via state changes applied
without a pop (e.g. snapshot restore), and are skipped lazily. A multi-queue reserve where the heap
top belongs to another queue falls back to a linear scan of the heap for the best entry of the
requested queue (rare; O(n) only when heaps of many queues interleave).

Oldest-ready age: each queue caches `(oldest_ready_id, oldest_ready_ms)`, updated when a Ready job
with a smaller `created_ms` arrives and invalidated when that job leaves Ready; `stats()` rescans
the ready heap only on invalidation.

## 2. WAL (`wal.blood`)

Record: `[u32 body_len][u32 crc32][u8 kind][payload]`; `body_len = 1 + payload.len()`; CRC32
(IEEE, reflected, table-driven, polynomial 0xEDB88320) covers kind + payload. Strings are
`u32 len + bytes`; integers little-endian. Kinds:

| kind | name | payload |
|---:|---|---|
| 1 | Enqueue | id u64, queue str, prio u32, run_at u64, max_attempts u32, created_ms u64, payload str |
| 2 | Reserve | id u64, queue str, worker str, lease_until u64 |
| 3 | Ack | id u64, at_ms u64, result str |
| 4 | Fail | id u64, retry_at u64, at_ms u64, err str |
| 5 | Dead | id u64, at_ms u64, err str |
| 6 | Requeue | id u64, at_ms u64, err str |
| 7 | Retry | id u64, at_ms u64 |
| 8 | Promote | id u64 |

Enqueue derives `Delayed` iff `run_at_ms > created_ms`, so replay does not read the clock; delayed
promotion is an explicit record for the same reason. `Reserve` carries the queue name so replay
selects with the same filter as live. `wal_scan` walks records and stops at the first short, bad
length or CRC-mismatching record, reporting the leftover as `torn_bytes` and the good prefix as
`valid_bytes`.

## 3. Storage (`store.blood`)

Data directory:

- `snapshot.bin` — `[u32 magic BQS1][u32 version][u64 base_seg][u64 next_id][u64 seq][8 x u64
  counters][u32 queue_rows] {[str name][6 x u64 counts]}...[u32 job_count] jobs...[u32 crc32]`.
  A job is `id, queue, prio, run_at, attempts, max_attempts, lease_until, state u8, worker, result,
  created_ms, finished_ms, payload`. `base_seg` is the WAL segment whose records are all folded in.
- `wal-NNNNNN.log` — service segments, rotated at `SEG_MAX = 4 MiB`. A segment number above
  `base_seg` is replayed at load.

`store_open(dir)` loads the snapshot (or empty), concatenates segments with `n > base_seg` in
ascending order, and replays. If the tail was torn, the valid prefix is folded into a fresh
snapshot (base = last segment) and the old segments are deleted, so later appends never follow
garbage.

Every store mutation = engine record → `store_flush`: append `log[flushed..]` to the current
segment via `Fs.open(.Append)` + `write_all`, `Fs.sync(SyncMode.Stable)` when durable, close.
`--no-fsync` skips the sync. `store_maybe_compact` snapshots (via `Fs.write_atomic`) and deletes
segments `<= base_seg`, clears `log`, and advances `seg_no` after `--compact-every` records
(default 20000). Compaction drops Done/Failed jobs whose `finished_ms` is older than the retention
window. A crash between snapshot rename and segment delete is safe: the snapshot's `base_seg`
ignores the old segments; replaying a segment already folded into the snapshot would re-apply
Enqueue for an existing id, which is why segments `<= base_seg` are skipped rather than deleted-first.

## 4. Server and workers (`server.blood`, `main.blood`)

One `http.App` layer (`AppS`) holds `state: Shared<Mutex<SrvState>>` where `SrvState` owns the
`Store` and worker config. The layer declares `needs { std.sys.Fs, std.sys.Process }`. Every
handler takes the mutex, calls a `store_*` operation (which flushes/fyncs while holding the lock),
and renders JSON with hand-built strings (`json_escape` for user text). `/api/stats` computes
`done_per_sec` from the acked delta since the previous sample (>= 500 ms apart).
`POST /api/worker/tick` reserves one job from the configured queues, runs the template, acks or
fails; `--workers N` forks N tasks running `worker_loop`, which loops on `run_tick_named` and
sleeps 50 ms (`std.tasks.sleep`, cancellation-aware) when idle. The scope joins/cancels them when
`http.serve` returns.

Command templates substitute `{payload}` and run via `sh -c`. Exit 0 → ack (result = stdout, clipped
to 400 chars); non-zero/spawn failure → fail (error = stderr).

The CLI is an HTTP client: `http.ClientFetch` with `ClientFetchConfig { allow_http: true,
allow_private_ips: true }` over `tls.Disabled` + `http.DnsLookup`, so `bloodqueue enqueue/stats/...`
talk to `--server` without TLS.

## 5. Bounds and errors

`QError { code, msg }`: `invalid_queue` (empty or > 64 bytes), `payload_too_large` (> 1 MiB),
`too_many_jobs` (1M), `too_many_queues` (64 distinct), `invalid_max_attempts` (0), `bad_snapshot`.
HTTP maps `payload_too_large` → 413, `too_many_jobs` → 507, others → 400.

## 6. Timestamps and time

`now_ms()` is `std.perf.now_ns() / 1_000_000` (monotonic ms since boot). Leases, backoff, oldest
age and retention all use it; there is no wall-clock dependency in the engine.
