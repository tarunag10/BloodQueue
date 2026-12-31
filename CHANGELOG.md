# Changelog

## 0.1.0

- Native Blood 0.0.28 rebuild: durable job queue (CRC32-framed WAL segments, binary-heap scheduler, delayed jobs, leases, retries/backoff, in-process workers, HTTP API + dashboard), CLI, HTTP API, web UI, VM + native tests
  and measured benchmarks (bench/).
- Added CI workflow pinned to checksum-verified Blood 0.0.28, CLI smoke script,
  `blood-lint.json`, project hygiene docs (CHANGELOG, CONTRIBUTING, SECURITY)
  and Dependabot.
