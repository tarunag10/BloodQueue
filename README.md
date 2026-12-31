# BloodQueue

A durable job queue and worker runtime written in [Blood](https://github.com/anomalyco/blood) 0.0.28:
an append-only segmented log, priorities, delayed jobs, retries with exponential backoff,
visibility-timeout leases, a worker pool, an HTTP API, a live dashboard, tests, and a measured
benchmark.

Status: **in build** — see the roadmap at the end of this file.

## Planned surface

- Jobs: `id`, `queue`, `payload` (bytes), `priority`, `run_at`, `attempts`, `max_attempts`, `lease_until`, `state`
- States: `ready -> reserved -> done | failed | delayed`; lease expiry returns a job to ready with
  attempt+1; `dead` after max attempts
- Storage: segment files with CRC32-framed records and a snapshot; crash recovery replays the tail;
  compaction drops completed jobs
- Scheduling: binary heap on (priority, run_at, id); delayed timer wheel; N in-process workers
- HTTP API: `POST /api/jobs`, `POST /api/jobs/{queue}/reserve?lease_ms=`, `POST /api/jobs/{id}/ack`,
  `POST /api/jobs/{id}/fail`, `GET /api/jobs/{id}`, `GET /api/stats`, `GET /api/dead`
- Dashboard: queue depth, in-flight, throughput, failure rate, dead-letter list, enqueue form
- Benchmarks vs a same-algorithm Python queue (heapq + file log) and vs `sqlite3` table queue
