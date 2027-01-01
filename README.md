# BloodQueue

A durable job queue and worker runtime written in [Blood](https://github.com/anomalyco/blood) 0.0.28:
priority scheduling on an explicit binary heap, delayed jobs, leases with expiry reaping, retries
with exponential backoff, dead-lettering with one-click retry, a CRC32-framed append-only WAL in
segments, snapshots + compaction, an HTTP API, a dark dashboard, in-process and CLI workers,
tests, and a measured benchmark against Python `heapq` and SQLite.

Everything is one native binary: the engine is pure Blood (no effects, unit-tested), the storage
layer writes snapshot + WAL segment files with `std.sys.Fs`, and the `http.App` layer serves the
JSON API and the browser UI.

## Status

Works and is exercised by tests and live runs:

- **Engine** (`engine.blood`, `wal.blood`, `queue.blood`): job model with states
  `Ready/Reserved/Delayed/Done/Failed/Dead`, explicit array binary heaps (ready: priority desc,
  run_at asc, id asc; delayed: run_at asc, id asc), due-delayed promotion, leases + `reap`,
  fail with `min(60s, 100ms * 2^attempts)` + jitter, dead-lettering, dead-letter retry, stats
  (per-queue depths, counters, oldest-ready age), bounds (1 MiB payload, 64 queues, 1M jobs, 64-byte
  queue names), typed `QError`s.
- **WAL** (`wal.blood`): `[u32 len][u32 crc32][u8 kind][payload]` records for
  Enqueue/Reserve/Ack/Fail/Dead/Requeue/Retry/Promote, table-driven IEEE CRC32, torn-tail tolerance,
  `replay(bytes)` reproduces the live state exactly (every live op applies its own record through
  the same `apply_record` used by replay).
- **Storage** (`store.blood`): snapshot codec (magic, version, base segment, counters, queue rows,
  jobs, trailing CRC32), WAL segment files `wal-NNNNNN.log` rotated at 4 MiB, load = snapshot +
  replay of segments above the snapshot's base segment, torn tail folded into a fresh snapshot on
  load, compaction drops Done/Failed older than the retention window, periodic snapshot every K
  records.
- **HTTP API + UI** (`server.blood`, `web_ui.blood`): every endpoint in the reference below,
  dark dashboard at `/` with stat cards, queue table, dead-letter table with Retry, enqueue form,
  and "Run a demo worker tick" / "Reap" / "Compact" buttons.
- **CLI** (`main.blood`): `serve`, client verbs over HTTP (`enqueue`, `reserve`, `ack`, `fail`,
  `get`, `stats`, `queues`, `dead`, `retry`, `reap`, `worker`), `dump`, `bench`, `bench-durable`,
  `help`, `version`, exit codes (0 ok, 1 API/IO error, 2 usage).
- **Workers**: `--workers N` forks N in-process workers that reserve from the configured queues,
  run `sh -c "<cmd with {payload}>"`, ack on exit 0, fail with backoff on non-zero (the HTTP
  server and workers share one `Shared<Mutex<SrvState>>`); `bloodqueue worker` is a client-side
  worker doing the same over the API.
- **Tests**: 33 tests (`blood test`): heap order, delayed promotion, lease expiry, retry/backoff +
  dead-lettering, bounds, replay == live, torn tail, CRC mismatch, snapshot round trip, compaction,
  durable directory round trip + torn tail on disk, concurrent reserve from 2 tasks, and HTTP tests
  for every endpoint via `http.call`.
- **Benchmark**: `bench/bench.py` → `bench/results.json` (numbers below).

Partial / caveats:

- **One listener.** `serve` binds a single `http.App` on `--port` (default 8119). The optional
  second HTTP port (8120) from the brief is not implemented; `--http-port` is not accepted.
- **Snapshot on clean shutdown**: snapshots are taken every `--compact-every` records (default
  20000), on `POST /api/compact`, at load after a torn tail, and `store_snapshot` is the clean
  shutdown path — but `http.serve` does not return on SIGINT/SIGTERM, so a killed server leaves a
  WAL tail that replays on the next start (verified in the live run), not a fresh snapshot.
- **Durability policy**: one WAL append per operation; `fsync` (`SyncMode.Stable`) per record by
  default (`--no-fsync` batches none: writes still append per record). The lock is held across the
  fsync, so writers serialize.
- **Workers share the server mutex** and run `sh -c` with no timeout or sandbox; a long job holds
  its lease until done (reaped only after the lease expires if the worker dies).
- **Timestamps** are monotonic milliseconds since boot (`std.perf.now_ns()/1e6`), not wall-clock
  epoch ms; across a reboot, persisted `run_at_ms`/`created_ms` are relative to the previous boot.
- **`/api/dead`** scans ids `1..next_id` per call (bounded by `limit` output, O(next_id) work).
- **`dump`** opens the directory like the server does (it will fold a torn tail into a snapshot).
- **max_jobs = 1_000_000** is enforced in `q_enqueue` but not exercised by a unit test (1M enqueues
  would dominate the suite).
- No auth, no TLS on the server, no `/metrics`, no per-queue pause/drain, no scheduled cron.

## Quickstart

```sh
export PATH="$HOME/.blood/bin:$PATH"
export BLOOD_CC=$HOME/.local/clang18/bin/clang

blood check                                  # ok: check
blood test                                   # 33 passed
blood build bloodqueue.main -o app           # ok: built bloodqueue.main -> app

./app help
./app bench 200000                           # one JSON line: pure engine ops/s, p50/p99, replay
./app bench-durable 20000 --data /dev/shm/bq # durable WAL append+fsync per record

# server: HTTP API + dashboard + 2 in-process workers on the default queue
./app serve --port 8119 --data data --workers 2 --queues default --exec 'sh -c "{payload}"'

# another terminal: the CLI is an HTTP client
./app enqueue default 'echo hello' --priority 5
./app stats
./app enqueue default 'echo later' --delay-ms 5000
./app reserve default --worker w1 --lease-ms 30000
./app ack 1 --result ok
./app fail 2 --error 'boom'
./app dead --limit 10
./app retry 2
./app worker default --worker cli-w --exec 'echo {payload}' --max 1

# local inspection of a data directory (snapshot + segment replay)
./app dump --data data
```

## API reference

Base URL `http://127.0.0.1:8119` (change with `--port`). All bodies are JSON.

| Method | Path | Body / query | Response |
|---|---|---|---|
| `GET` | `/` | — | dark dashboard (HTML) |
| `GET` | `/api/health` | — | `{"ok":true,"service":"bloodqueue","jobs":N,"records":N,"log_bytes":N,"snapshots":N,"persist":bool,"uptime_ms":N}` |
| `POST` | `/api/jobs` | `{"queue":"default","payload":"...","priority":0,"delay_ms":0,"max_attempts":3}` (only `queue`,`payload` required) | `201 {"id":N,"state":"ready"\|"delayed"}`; `400` invalid json/queue/max_attempts; `413` payload > 1 MiB; `507` table full |
| `POST` | `/api/jobs/reserve` | `{"queue":"default","worker":"w1","lease_ms":30000}` | `200` Job JSON or `204` when nothing is ready |
| `POST` | `/api/jobs/{id}/ack` | `{"result":"ok"}` | `200` Job JSON (`state":"done"`; idempotent on a Done job); `404` unknown; `409 {"error":"not_reserved","detail":...}` |
| `POST` | `/api/jobs/{id}/fail` | `{"error":"..."}` | `200 {"id":..,"state":"delayed"\|"dead","attempts":N,"max_attempts":N,"run_at_ms":N,"result":"..."}`; `404`; `409` if not reserved |
| `GET` | `/api/jobs/{id}` | — | `200` Job JSON; `404` |
| `GET` | `/api/queues` | — | `[{"queue":"default","ready":N,"reserved":N,"delayed":N,"done":N,"failed":N,"dead":N,"oldest_ready_age_ms":N}, ...]` |
| `GET` | `/api/stats` | — | totals + per-state depths, `enqueued/acked/fail_attempts/dead_total/reaped/retried/promoted`, `oldest_ready_age_ms`, `log_bytes`, `records`, `done_per_sec`, `persist`, `uptime_ms`, `workers`, `worker_cmd` |
| `GET` | `/api/dead` | `?limit=50` (max 500) | array of Dead Job JSON |
| `POST` | `/api/dead/{id}/retry` | — or `{}` | `200` Job JSON (Ready, attempts reset); `404`; `409` if not Dead/Ready |
| `POST` | `/api/reap` | — or `{}` | `{"reaped":N}` |
| `POST` | `/api/worker/tick` | — or `{}` | `{"ran":true,"id":N,"ok":bool,"state":"done"\|"delayed"\|"dead","output":"..."}` or `{"ran":false,"reason":"no_ready_job"}` |
| `POST` | `/api/compact` | — or `{}` | `{"dropped":N}` (drops Done/Failed older than retention, writes a snapshot) |

Job JSON: `{"id","queue","payload","priority","run_at_ms","attempts","max_attempts","lease_until_ms","state","worker","result","created_ms","finished_ms"}`.
States: `ready`, `reserved`, `delayed`, `done`, `failed`, `dead`.

Verified transcript (server started with `./app serve --port 8119 --data data/curl3 --workers 1 --queues default --exec 'sh -c "echo ran:{payload}"'`; the worker acked job 1 within a second):

```
$ curl -s localhost:8119/api/health
{"ok":true,"service":"bloodqueue","jobs":0,"records":0,"log_bytes":0,"snapshots":0,"persist":true,"uptime_ms":21675}
$ curl -s -X POST localhost:8119/api/jobs -H 'content-type: application/json' -d '{"queue":"default","payload":"hello-worker","priority":2}'
{"id":1,"state":"ready"}
$ curl -s -X POST localhost:8119/api/jobs -H 'content-type: application/json' -d '{"queue":"manual","payload":"alpha","max_attempts":1}'
{"id":2,"state":"ready"}
$ curl -s localhost:8119/api/stats      # after 0.7s: the in-process worker ran job 1 to done
{"ok":true,"service":"bloodqueue","jobs":2,"ready":1,"reserved":0,"delayed":0,"done":1,"failed":0,"dead":0,"enqueued":2,"acked":1,"fail_attempts":0,"dead_total":0,"reaped":0,"retried":0,"promoted":0,"oldest_ready_age_ms":741,"log_bytes":215,"records":4,"done_per_sec":0,"persist":true,"uptime_ms":22507,"workers":1,"worker_cmd":"sh -c \"echo ran:{payload}\""}
$ curl -s -X POST localhost:8119/api/jobs/reserve -H 'content-type: application/json' -d '{"queue":"manual","worker":"curl","lease_ms":60000}'
{"id":2,"queue":"manual","payload":"alpha","priority":0,"run_at_ms":135961422,"attempts":0,"max_attempts":1,"lease_until_ms":136022266,"state":"reserved","worker":"curl","result":"","created_ms":135961422,"finished_ms":0}
$ curl -s -X POST localhost:8119/api/jobs/2/fail -H 'content-type: application/json' -d '{"error":"boom"}'
{"id":2,"state":"dead","attempts":1,"max_attempts":1,"run_at_ms":135961422,"result":"boom"}
$ curl -s 'localhost:8119/api/dead?limit=5'
[{"id":2,"queue":"manual","payload":"alpha","priority":0,"run_at_ms":135961422,"attempts":1,"max_attempts":1,"lease_until_ms":0,"state":"dead","worker":"","result":"boom","created_ms":135961422,"finished_ms":135962324}]
$ curl -s -X POST localhost:8119/api/dead/2/retry
{"id":2,"queue":"manual","payload":"alpha","priority":0,"run_at_ms":135962398,"attempts":0,"max_attempts":1,"lease_until_ms":0,"state":"ready","worker":"","result":"","created_ms":135961422,"finished_ms":0}
$ curl -s -X POST localhost:8119/api/worker/tick     # the tick worker serves --queues default, not "manual"
{"ran":false,"reason":"no_ready_job"}
$ curl -s localhost:8119/api/queues
[{"queue":"default","ready":0,"reserved":0,"delayed":0,"done":1,"failed":0,"dead":0,"oldest_ready_age_ms":0},{"queue":"manual","ready":1,"reserved":0,"delayed":0,"done":0,"failed":0,"dead":0,"oldest_ready_age_ms":1016}]
$ curl -s -X POST localhost:8119/api/compact
{"dropped":0}
$ curl -s -o /dev/null -w "GET / %{http_code} %{content_type}\n" localhost:8119/
GET / 200 text/html; charset=utf-8
```

Other verified curl checks in the same session: `POST /api/jobs/reserve` on an empty queue → `204`;
`POST /api/jobs/99/ack` → `404`; `POST /api/jobs/5/fail` while delayed → `409 {"error":"not_reserved","detail":"job is delayed"}`;
`POST /api/jobs` with `{broken` → `400 invalid_json`; `POST /api/reap` with an expired 200 ms lease → `{"reaped":2}`;
after `POST /api/compact` the data dir holds `snapshot.bin` only and a restart keeps every job
(`./app dump --data data/curl` showed `snapshots:1, torn_bytes:0, records:20`).

## Architecture

```
                       ┌──────────────────────────── one process ────────────────────────────┐
 HTTP :8119            │  http.App layer AppS(Shared<Mutex<SrvState>>)                        │
 GET /  GET /api/*     │   routes (14) → dispatch → encode JSON / proxies & errors            │
                       │        │                                                             │
 Shared<Mutex<...>>    │        ▼                                                             │
 ┌──────────────┐      │  ┌────────────────────────┐      ┌───────────────────────────────┐  │
 │ SrvState     │◄─────┼──┤ Store                  │      │ QueueState (pure engine)      │  │
 │  st: Store   │      │  │  q: QueueState         │◄────►│  jobs: Map<u64, Job>          │  │
 │  demo_cmd    │      │  │  dir, seg_no, seg_bytes│      │  ready: Vec<ReadyEntry> heap  │  │
 │  queues      │      │  │  durable, flushed, ... │      │  delayed: Vec<DelayEntry> heap│  │
 │  workers, ...│      │  └───┬───────────┬────────┘      │  reserved: Vec<u64>           │  │
 └──────────────┘      │      │           │               │  qnames/qindex, counters, seq │  │
        ▲               │      │ append    │ snapshot      │  log: Vec<u8> (WAL bytes)     │  │
        │               │      ▼           ▼               └───────────────────────────────┘  │
 ┌──────┴───────┐      │  wal-NNNNNN.log  snapshot.bin        every live op: encode record →   │
 │ N forked     │      │  (CRC32-framed)  (magic+crc32)       apply_record → append to log →   │
 │ workers      │      │  segments        base_seg            store_flush (append + fsync)     │
 │ run sh -c    │      └──────────────────────────────────────────────────────────────────────┘
 │ template     │          load: snapshot_decode → replay segments with n > base_seg
 └──────────────┘               → torn tail tolerated (stops at first bad record; folded)
```

WAL record kinds: `1 Enqueue(id, queue, prio, run_at, max_attempts, created_ms, payload)`,
`2 Reserve(id, queue, worker, lease_until)`, `3 Ack(id, at_ms, result)`, `4 Fail(id, retry_at, at_ms, err)`,
`5 Dead(id, at_ms, err)`, `6 Requeue(id, at_ms, err)` (lease expiry → Ready, attempts+1),
`7 Retry(id, at_ms)` (dead → Ready, attempts reset), `8 Promote(id)` (delayed → Ready).
All replay paths go through `apply_record`; `replay(bytes)` is tested to produce the same
fingerprint as the live state (jobs, counters, per-queue counts, next_id, seq).
See `docs/ARCHITECTURE.md` for the design details and invariants.

## Benchmark

Measured on this host: **AMD EPYC Processor (with IBPB) · 8 CPUs · Linux 6.8.0-163-generic ·
Python 3.14.9**. Medians of 3 runs; commands and raw runs in `bench/results.json`.
`python3 bench/bench.py --runs 3 --n 200000 --durable-n 20000`
Data dir `/dev/shm/bq-bench` (tmpfs: an `fsync` costs ~8 µs there instead of ~3.6 ms on the disk,
so the durable row isolates queue/WAL work while still issuing one fsync per record).

| workload | Blood ops/s | Python ops/s | Blood ms | Python ms | speedup (ops/s) |
|---|---:|---:|---:|---:|---:|
| pure engine: 200000 enqueue + 200000 reserve+ack (3n ops, in-process, WAL framing in Blood) | 823,700 | 464,631 | 728.4 | 1291.3 | 1.77x |
| durable: 20000 jobs = 60000 ops, WAL append + fsync per record vs SQLite WAL FULL | 102,382 | 25,649 | 586.0 | 2339.2 | 3.99x |
| durable (no fsync): 20000 jobs = 60000 ops, WAL append per record vs SQLite WAL FULL | 102,863 | 25,649 | 583.3 | 2339.2 | 4.01x |

- Pure engine latency per reserve+ack cycle: Blood p50 **1,560 ns** / p99 **9,550 ns**;
  Python p50 2,310 ns / p99 7,861 ns. **Blood loses on the p99 tail** (1.22x slower): the median
  is 1.48x better, but a few cycles hit `std.Map` growth / first-touch pages on the job table.
- Replay of the whole 200k-job WAL (27.7 MB, 600k records): **650.1 ms**; snapshot encode of the
  same 200k jobs (17.5 MB): **101.3 ms**.
- The Python "pure" baseline is `heapq`+`dict` and writes no log; Blood frames and CRC32s every
  record in the same loop, so the 1.77x understates the equal-work gap. Both run in-process with no
  I/O.
- SQLite row: `bench/sqlite_baseline.py` runs WAL mode, `synchronous=FULL`, autocommit (one fsync
  per statement: INSERT, UPDATE reserve, UPDATE ack = 3 per job) with an index on
  `(state, queue, priority DESC, run_at_ms, id)`; Blood appends and fsyncs 3 WAL records per job.
  Both did 60,000 durable operations (`flushes` 60,000 each in `results.json`). On a real disk both
  are dominated by fsync (~3.6 ms per call here): with 20k jobs Blood would spend 60k fsyncs
  ≈ 216 s; that is why the row uses tmpfs. `--no-fsync` (append without sync) is within noise of
  the durable row on tmpfs, where an fsync costs ~8 us; on the ext4 disk it is ~17 us per append
  vs ~3.6 ms per fsync.
- Run-to-run variance: an earlier 3-run batch of the same binary measured Blood pure at 787,648
  ops/s vs Python 525,324 (1.50x) and durable 96,155 vs 27,083 (3.55x); `results.json` holds the
  final batch quoted above. The "Blood loses" facts are stable across both: p99 tail and pure
  p99 vs Python.

## Tests

`blood test` → `ok listed=0 picked=33 executed=33 passed=33 failed=0 skipped=0 refused=0`.
`blood test --engine vm` runs 21 pure tests (engine, WAL, store codecs, snapshot/compaction,
replay/torn-tail, bounds, 2-task concurrency is native-only along with the 12 HTTP/storage tests).

What is covered: heap ordering `(priority desc, run_at, id)`, delayed heap order, delayed promotion
before/at run_at, lease expiry (ready with attempts+1; dead at max_attempts), retry backoff value
and delayed→dead→retry cycle, stats counters and oldest-ready age, bounds errors, replay == live on
a mixed workload, torn tail / CRC mismatch / truncated logs, snapshot round trip and scheduling
order after restore, snapshot + tail replay == live, snapshot CRC rejection, compaction retention,
durable dir store round trip (fsync on), torn tail on disk + continued appends, compaction leaving
an empty segment set that reloads, two tasks reserving 200 jobs concurrently (no duplicates, all
reserved), and HTTP tests for `/`, health, stats, queues, enqueue, get, reserve, ack, fail,
dead/retry, reap, worker tick, compact, invalid input (400/413), 404, 409, and distinct concurrent
reserves.

## Layout

| file | LOC | role |
|---|---:|---|
| `engine.blood` | 200 | Job, JobState, limits, `QError`, backoff, byte/string codec |
| `wal.blood` | 234 | CRC32, record framing, record encoders, `wal_scan` |
| `queue.blood` | 1067 | heaps, ready/delayed scheduling, leases, retry/dead, apply/replay, stats, fingerprint |
| `store.blood` | 478 | snapshot codec, compaction, segment files, flush, durable store ops |
| `server.blood` | 497 | JSON rendering, dispatch, routes, worker tick, `AppS` layer |
| `web_ui.blood` | 211 | inline dark dashboard |
| `main.blood` | 420 | CLI (client verbs, serve + workers, dump, bench) |
| `bench.blood` | 141 | in-process bench + durable bench JSON |
| `queue_tests.blood` | 346 | engine tests |
| `store_tests.blood` | 194 | snapshot / compaction / durable dir tests |
| `server_tests.blood` | 247 | HTTP tests via `http.call` |
| `bench/bench.py` | 197 | runner: medians, markdown table, results.json |
| `bench/baseline.py` | 114 | heapq + dict baseline |
| `bench/sqlite_baseline.py` | 111 | SQLite WAL FULL baseline |
| `package.blood` | 15 | package (http + tls deps) |

## Not done yet

- Second HTTP listener on 8120 (single `http.App` on `--port` 8119 as allowed).
- Signal-driven graceful shutdown snapshot (`serve` loops until killed).
- Per-record `--sync-every N` batching flag (default is fsync per record; `--no-fsync` is all-or-none).
- 1M-job bound has no unit test.
- No queue pause/purge, no job cancellation, no result store beyond `result` string.
- `/api/dead` is O(next_id) per call; no dedicated dead-letter index.

## Roadmap

- Dead-letter index + cursor pagination for large tables.
- Delayed-job timer wheel per queue instead of one global delayed heap.
- Two listeners (queue daemon + separate admin/UI port) and signal-driven clean shutdown snapshot.
- Optional per-queue worker pools, command timeouts, and structured worker results.

## Blood fleet

Part of the [BloodWorks](https://github.com/tarunag10/BloodWorks) Blood fleet — hub README, [catalog](https://github.com/tarunag10/BloodWorks/blob/main/catalog.json) and the generated [verification ledger](https://github.com/tarunag10/BloodWorks/blob/main/docs/FLEET_VERIFICATION.md).

<details>
<summary>All 30 Blood repositories</summary>

- [BloodWorks](https://github.com/tarunag10/BloodWorks) — hub: catalog, ledger, shared packages
- [Blood-AI-Switchboard](https://github.com/tarunag10/Blood-AI-Switchboard)
- [BloodAPI](https://github.com/tarunag10/BloodAPI)
- [BloodAgentOS](https://github.com/tarunag10/BloodAgentOS)
- [BloodBenchmark](https://github.com/tarunag10/BloodBenchmark)
- [BloodBrowser](https://github.com/tarunag10/BloodBrowser)
- [BloodBuild](https://github.com/tarunag10/BloodBuild)
- [BloodCache](https://github.com/tarunag10/BloodCache)
- [BloodCode](https://github.com/tarunag10/BloodCode)
- [BloodContextForge](https://github.com/tarunag10/BloodContextForge)
- [BloodContract](https://github.com/tarunag10/BloodContract)
- [BloodDB](https://github.com/tarunag10/BloodDB)
- [BloodDeploy](https://github.com/tarunag10/BloodDeploy)
- [BloodDocument](https://github.com/tarunag10/BloodDocument)
- [BloodDrive](https://github.com/tarunag10/BloodDrive)
- [BloodEvidence](https://github.com/tarunag10/BloodEvidence)
- [BloodFlow](https://github.com/tarunag10/BloodFlow)
- [BloodGit](https://github.com/tarunag10/BloodGit)
- [BloodInference](https://github.com/tarunag10/BloodInference)
- [BloodLegalLint](https://github.com/tarunag10/BloodLegalLint)
- [BloodObserve](https://github.com/tarunag10/BloodObserve)
- [BloodQueue](https://github.com/tarunag10/BloodQueue)
- [BloodReason](https://github.com/tarunag10/BloodReason)
- [BloodRegulatory](https://github.com/tarunag10/BloodRegulatory)
- [BloodResearch](https://github.com/tarunag10/BloodResearch)
- [BloodStudio](https://github.com/tarunag10/BloodStudio)
- [BloodTerminal](https://github.com/tarunag10/BloodTerminal)
- [BloodTest](https://github.com/tarunag10/BloodTest)
- [BloodTransaction](https://github.com/tarunag10/BloodTransaction)
- [BloodVector](https://github.com/tarunag10/BloodVector)

</details>


## Landing page and Vercel deployment

`site/index.html` is a self-contained static landing page for this project (inline CSS/JS, one
`screenshot.png`, no external fonts or CDNs). `vercel.json` at the repo root points at it.

**Vercel dashboard:** import this repository → Framework Preset **Other** → Root Directory `./` →
Build Command *(leave empty)* → Output Directory `site` → Deploy. The page is served at `/`.

**Vercel CLI:**

```sh
npm i -g vercel
vercel login
vercel --prod
```

**From CI or another agent with a token** (never commit the token):

```sh
VERCEL_TOKEN="$VERCEL_TOKEN" npx vercel --prod --yes
```
