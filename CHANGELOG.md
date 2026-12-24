# Changelog

## 0.1.0 - 2026-12-24

First release.

- Durable job queue in one SQLite file (WAL mode): enqueue with delay,
  priority, idempotency key and per-job attempt limit; batch enqueue.
- At-least-once delivery: atomic claim with a lease (visibility timeout),
  heartbeat, ack, nack with exponential backoff and jitter, release.
- Fencing tokens: every claim gets a number that only goes up; ack, nack and
  heartbeat are refused once the job has been claimed again.
- Dead-letter queue with the last error; `dead list | retry | purge`.
- FIFO groups (in order, one at a time) and recurring jobs.
- Schema migrations tracked in a `schema_version` table (currently version 2).
- Worker runtime: `durableq worker --queue q --concurrency N module:function`
  with automatic heartbeats, per-job timeout, graceful Ctrl-C shutdown and
  JSON log lines.
- `stats`, `peek`, `prune`, `bench`, `--json` on every command.
- Test harness: an invariant checker, a deterministic single-process
  simulation with a fake clock, and a chaos harness that kills and freezes
  real worker processes. Three deliberate bugs (hidden `--bug` flag) show
  that the checks catch real mistakes.
