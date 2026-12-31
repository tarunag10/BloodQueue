# Security

BloodQueue is a local-first Blood 0.0.28 system: durable job queue (CRC32-framed WAL segments, binary-heap scheduler, delayed jobs, leases, retries/backoff, in-process workers, HTTP API + dashboard).
Report vulnerabilities privately via GitHub security advisories.

- The HTTP API/dashboard binds loopback; there is no authentication — front it
  with a proxy before exposing it to untrusted networks.
- All inputs are bounded (request size, job payload, key/value sizes); malformed
  requests return errors rather than panics.
- Data lives in a local directory given by `--data`; no credentials or external
  network calls are used by the engine.
