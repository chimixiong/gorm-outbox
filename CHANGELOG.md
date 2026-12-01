# Changelog

English | [简体中文](CHANGELOG_zh-CN.md)

Versions follow SemVer. During 0.x, minor releases may change the API; check this file before upgrading.

## Unreleased

Fixes and small additions on top of v0.1.0:

- `internal/store` docs now state explicitly that claim order is undefined: it usually follows
  `idx_outbox_claim` (approximately earliest-due-first) but that is the optimizer's plan, not a
  promise. A deliberate non-change: adding `ORDER BY scheduled_at` was tested and rejected — on
  MySQL 8.4 it triggers a filesort, and under `FOR UPDATE SKIP LOCKED` a filesort locks every
  matching row instead of stopping at `LIMIT`, which collapses concurrent claiming. Consumers
  needing order must reassemble with `Message.ID`. No behavior change.
- Validation error messages for `write.Config.MaxPayload`, `write.Config.NotifyLogInterval` and
  `drain.Config.StoreLogInterval` now say "must not be negative" instead of "must be > 0";
  zero stays a valid "use the default" value, only negatives are rejected. Behavior is unchanged.
- `contrib/redisnotify`: failure logs are now rate-limited per table instead of sharing one global
  window, so one flapping table no longer swallows another table's failure logs. New options
  `WithQueueSize` (pending-queue capacity, default 1024) and `WithWarnLogInterval` (failure-log
  window, per table, default 10s); zero means the default and negatives are rejected by `New`.
- The `outbox` package doc example no longer swallows errors; `examples/handlerpublisher` now
  documents that a handler panic becomes a retryable error, so deterministic failures should
  return `publish.Permanent(err)` instead of panicking.

## v0.1.0

Initial release. Transactional Outbox: business writes and message delivery share one database
transaction, and a background Drainer delivers the messages asynchronously. MySQL 8.0+ and GORM
only; the core packages pull in no middleware client.

### Write side (outbox/write)

- `NewWriter(*Config)` returns a `Writer`: safe for concurrent use and holds no connection.
  It binds its own SQL layer from `Config.Table`, so callers only pass a `db` where one is needed.
- `Insert(ctx, tx, msgs...)` writes outbox rows inside the caller's transaction. The library does not
  inspect whether the handle is a transaction; callers must pass the `tx` from `db.Transaction`.
- Validation: `Route` non-empty and at most 128 characters, `Payload` non-empty and at most 65535 bytes (the MySQL `BLOB` limit),
  `Headers` at most 8 KiB once serialized. `scheduled_at` is never written by the caller; the column
  default stamps the first delivery time.
- `Notify(ctx)` announces new messages after the transaction commits, optionally with `WithNotifier`.
  Failures are only logged, with rate limiting; they never affect the write or correctness.
- `Migrate(db)` creates the table and its `idx_outbox_claim` index, or fills in missing columns and
  indexes on an existing table; it is repeatable and takes no migration lock, so a release job or a
  single instance must run it. It does not alter existing index definitions. InnoDB and manual column
  changes are the caller's responsibility.
- `Requeue(ctx, db, ids...)` puts idle dead letters back into pending; a dead letter that still holds a
  lease is refused.

### Delivery side (outbox/drain)

- `NewDrainer(cfg, db, publisher)` returns a `Drainer`. It binds its own SQL layer from `Config.Table`.
  `Run` blocks, `Close` is idempotent and stops `Run` (call it after `Run` starts; before that it is a
  no-op), and `RunOnce` / `RunOnceRoute` serve tests and manual draining.
- Claim: `FOR UPDATE SKIP LOCKED` plus a lease. `attempts` is incremented on claim and doubles as the
  fencing token for writeback. Deadlines are computed on the database clock, never the app clock.
  `headers` is assumed to be written by this library; manual shape changes are the user's responsibility.
- Writeback: success deletes the row, a retryable failure reschedules it with exponential backoff and
  equal jitter, and a permanent failure or `MaxAttempts` moves it to dead letters (`dead_at` kept,
  `scheduled_at` pushed 100 years ahead by the database clock). Retry/dead writes remain per-row.
- `WritebackTimeout` bounds writeback with a context detached from `Run` cancellation, so a graceful
  shutdown does not automatically fail the in-flight batch.
- Downstream failures never stop the loop: claim errors back off and retry, a failed writeback does not
  affect the rest of the batch, and a publishing panic becomes that message's error.
- Wakeup: `WithSubscriber` injects a subscription source and fans signals out to a capacity-1 channel
  per worker, so bursts collapse. Without a subscriber the loop is pure polling.

### SQL layer (internal/store)

- Not exported. It is the single SQL entry point for one table: `Insert`, `Claim`, `Delete`,
  `RetryLater`, `DeadLetter`, `Requeue`. The table name is validated against a whitelist at
  construction and only concatenated afterwards.
- The `Writer` and the `Drainer` each build one `Store` from their own `Config.Table` and hold it, so no
  caller ever constructs or passes a `Store`.
- Claim uses `idx_outbox_claim(route, dead_at, scheduled_at)`; existing tables with the old index need a
  manual rebuild.
- Non-MySQL connections fail when a MySQL-specific statement runs.

### Contracts and utilities

- `outbox/message`: `Message`, `Header` and functional options. Pure data, no dependencies.
- `outbox/publish`: the `Publisher` contract (equal-length per-message attribution, panic containment,
  honouring the context deadline, propagating `Message.ID`), plus `PublishFunc`, `PublishEach`,
  `Permanent` and `IsPermanent`.
- `outbox/notify`: `Notifier`, `Subscriber`, `NotifySubscriber` and an in-process implementation.
  Wakeups are an accelerator only: lost, duplicated or out-of-order signals do not affect correctness.
- `outbox/log`: a minimal `Logger` interface with global `SetLogger` and `DefaultLogger`, backed by
  `log/slog` by default. High-frequency logs go through a window-based `Limiter`.

### Optional integrations (outbox/contrib)

- `redisnotify`: wakeups over Redis pub/sub, with a channel prefix, publish coalescing by minimum gap,
  a publish timeout, a dropped-signal counter and `Close` to stop background goroutines.
- `otelprop`: writes the traceparent into message headers and restores the parent context on the
  delivery side.

### Examples and extras

- `examples/kafkapublisher`, `examples/httppublisher` and `examples/handlerpublisher`: downstream adapter
  examples showing per-message attribution, ID propagation and permanent failure classification.
- `examples/workerservice`: the minimal way to attach a `Drainer` to a process lifecycle.
- `deploy/`: docker-compose and configs for MySQL and a Redis Cluster, used by the integration tests.
- `config/`: the writer and drainer defaults as reference YAML (the library does not read them).

### Semantics and limits

- Delivery is at-least-once. Duplicates are expected input, so consumers must be idempotent.
- No ordering is guaranteed, not even with a single instance and `Workers` set to 1. Use `Message.ID` to
  reassemble order on the consumer side when needed.
- The library does not deduplicate, and does not guarantee exactly-once delivery, delivery history or
  exact `scheduled_at` timing.
- Rows are deleted on success, so table size tracks the current backlog only.
