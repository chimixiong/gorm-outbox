# Changelog

English | [简体中文](CHANGELOG_zh-CN.md)

Versions follow SemVer. During 0.x, minor releases may change the API; check this file before upgrading.

## v0.4.0

Adds a runtime transaction check to `Writer.Insert`. One behavior change, see the migration note.

### Changed

- `Writer.Insert` now rejects non-transaction handles at runtime: `nil`, a plain `*gorm.DB` such as the
  root handle from `gorm.Open`, and a handle whose `Begin` already failed all return an error, including
  for empty batches. The check accepts any `ConnPool` implementing `gorm.TxCommitter`, so `*sql.Tx` and
  the `*gorm.PreparedStmtTX` used with `PrepareStmt` keep working. Migration: pass the `tx` from
  `db.Transaction`; call sites that passed the root `db` used to insert rows outside the business
  transaction (ghost messages) and now fail.

## v0.3.1

### Fixed

- The `examples/httppublisher` reference now drains at most 4 KiB of the response body, matching the
  publisher documentation: small responses still allow connection reuse, and oversized ones cannot
  hold the connection open for recycling.

## v0.3.0

Tightens `BackoffBase` validation and corrects the documentation. No public API change.

### Changed

- `Config.BackoffBase` must be at least 1ms: `scheduled_at` is a `datetime(3)` column, so a shorter
  backoff rounds to the current millisecond and retries immediately. Migration: raise any
  sub-millisecond value; such values already behaved as an immediate retry.

### Docs

- Clarified `IdleInterval` (idle polling plus immediate continuation after a fully delivered full
  batch), `MaxAttempts` (a retryable failure reaches a dead letter only when that final claim still
  fails; `Permanent` still goes straight there), the clock sources of `created_at`/`updated_at`, and
  which `headers` JSON shapes make `Claim` fail.

## v0.2.0

Compatibility release for 0.x users: one public API removal, `tracestate` propagation, and corrected
documentation. See the removal note for the migration path.

### Added

- `otelprop` now propagates `tracestate` in addition to `traceparent`: `WithTrace` writes both headers
  and `ContextWithHeaders` restores both.

### Changed

- CI tests against MySQL 8.0 and 8.4 and now also runs `golangci-lint` and `govulncheck`.

### Fixed

- `httppublisher` no longer emits duplicate `Content-Type` or `outbox-id` headers, and `kafkapublisher`
  no longer emits a duplicate `outbox-id`: the adapters own those keys and skip them in message headers.
- `handlerpublisher.New` copies the handler map, so mutating the caller's map afterwards cannot race.
- Writeback errors in the Drainer carry the `outbox: ` prefix.

### Docs

- Route matching follows the column collation: case variants may be the same route, and trailing spaces
  depend on `PAD_ATTRIBUTE`.
- `Message.ID` is only guaranteed to increase on a single-table auto-increment sequence.
- The public entry points document that `ctx` must not be nil.

### Removed

- `Drainer.RunOnce` and `Drainer.RunOnceRoute`. They ran a single cycle outside the `Run`/`Close`
  lifecycle and returned the claim count rather than the delivered count, so a script could not tell a
  fully delivered batch from a fully failed one. Migration: drain through `Run` (it has no
  single-cycle boundary) and stop it with `Close`; to exercise a `Publisher` on its own, call it
  directly or through `publish.PublishEach`.
  The library no longer exposes a one-shot drain that spans every route of a table.

## v0.1.0

Initial release. Transactional Outbox: business writes and message delivery share one database
transaction, and a background Drainer delivers the messages asynchronously. MySQL 8.0+ and GORM
only, delivery is polling-only, and the core packages pull in no middleware client. Requires Go
1.26+; the minimum follows the patched `golang.org/x/text`, `klauspost/compress` and OpenTelemetry
releases.

### Write side (outbox/write)

- `NewWriter(*Config)` returns a `Writer`: safe for concurrent use and holds no connection. It binds
  its own SQL layer from `Config.Table`, so callers only pass a `db` where one is needed. It takes no
  options.
- `Insert(ctx, tx, msgs...)` writes outbox rows inside the caller's transaction and returns no
  generated ID. A nil handle is rejected even for an empty batch, but the library does not inspect
  whether the handle is really a transaction: callers must pass the `tx` from `db.Transaction`.
  Any failing message rejects the whole call before a row is written.
- Validation: `Route` non-empty and at most 128 characters, `Payload` non-empty and at most 65535
  bytes (the MySQL `BLOB` limit), `Headers` at most 8 KiB once serialized. `scheduled_at` is never
  written by the caller; the column default stamps the first delivery time.
- `Migrate(ctx, db)` creates the table and its `idx_outbox_claim` index, or fills in missing columns
  and indexes on an existing table. It wraps GORM `AutoMigrate`, which also aligns existing column
  types and lengths to the model (for example `varchar(64)` to `varchar(128)`), so expect
  `ALTER TABLE` on large tables. It is repeatable, takes no migration lock (run it from a release job
  or a single instance), and does not alter existing index definitions. InnoDB and manual column
  changes are the caller's responsibility.
- `Requeue(ctx, db, ids...)` puts idle dead letters back into pending; a dead letter that still holds
  a lease is refused.
- The write side never pushes: there is no post-commit notification step, so new rows are found by
  the Drainer's poll and `IdleInterval` is the write-side latency knob too.
- `NewWriter` logs `outbox: 写入器就绪` with the table, so it can be compared directly with the
  Drainer's startup log.

### Delivery side (outbox/drain)

- `NewDrainer(cfg, db, publisher)` returns a `Drainer`. It binds its own SQL layer from
  `Config.Table` and takes no options. `Run` blocks, `Close` is idempotent and stops `Run`, and
  `RunOnce` / `RunOnceRoute` serve tests and manual draining.
- `Close` before `Run` marks the Drainer closed, and the following `Run` returns `context.Canceled`
  without starting anything, so `go Run(ctx); Close(ctx)` cannot leave a polling loop behind.
- If the context passed to `Close` ends, `Close` returns `ctx.Err()` even when the workers finish
  concurrently. The caller's shutdown deadline is always observable instead of depending on select
  ordering.
- Delivery is polling-only. Each worker runs one cycle, then sleeps for `IdleInterval` (no backlog),
  `ErrorInterval` (failed claim) or `MinRetryInterval` (full batch with failures); a full batch that
  was fully delivered goes straight into the next cycle. There is no subscriber, push channel or
  broker wakeup to run or to lose.
- Claim: `FOR UPDATE SKIP LOCKED` plus a lease. `attempts` is incremented on claim and doubles as the
  fencing token for writeback. Deadlines are computed on the database clock, never the app clock.
  Claim order is undefined: it usually follows `idx_outbox_claim`, but that is the optimizer's plan,
  not a promise. `headers` is assumed to be written by this library; manual shape changes are the
  user's responsibility.
- Writeback: success deletes the row, a retryable failure reschedules it with exponential backoff and
  equal jitter, and a permanent failure or `MaxAttempts` moves it to dead letters (`dead_at` kept,
  `scheduled_at` pushed 100 years ahead by the database clock). Retry and dead writes stay per-row so
  one bad row cannot take down a batch.
- `MaxAttempts` counts total claims including the first delivery (30 means 30 deliveries and
  29 retries) and must be in `[1, 1000]`.
- `WritebackTimeout` bounds writeback with a context detached from `Run` cancellation, so a graceful
  shutdown does not automatically fail the in-flight batch.
- `Config.Validate` requires `Lease > PublishTimeout + WritebackTimeout`, fills zero values with the
  documented defaults and rejects negative ones. `Workers` is capped at 100 to catch typos before
  they create an unbounded number of goroutines and concurrent claims.
- Downstream failures never stop the loop: claim errors back off and retry, a failed writeback does
  not affect the rest of the batch, and a publishing panic becomes that message's error.
- `PublishEach` checks `ctx.Err()` before each call and returns the context error for the remaining
  messages, which are retried later. A publisher that blocks cannot be interrupted, so it must honour
  the context itself.
- `PublishLogInterval` (default 10s) gates per-message publish failure logs; every failure attempts
  a log, but one shared window allows at most one line across the batch. `StoreLogInterval`
  (default 10s) gates database error logs.

### SQL layer (internal/store)

- Not exported. It is the single SQL entry point for one table: `Insert`, `Claim`, `Delete`,
  `RetryLater`, `DeadLetter`, `Requeue`. The table name is validated against a whitelist at
  construction and only concatenated afterwards.
- The `Writer` and the `Drainer` each build one `Store` from their own `Config.Table` and hold it, so
  no caller ever constructs or passes a `Store`.
- Claim uses `idx_outbox_claim(route, dead_at, scheduled_at)`; existing tables with the old index need
  a manual rebuild.
- Non-MySQL connections fail when a MySQL-specific statement runs.

### Contracts and utilities

- `outbox/message`: `Message`, `Header` and functional options. Pure data, no dependencies.
- `outbox/publish`: the `Publisher` contract (equal-length per-message attribution, panic
  containment, honouring the context deadline, propagating `Message.ID`), plus `PublishFunc`,
  `PublishEach`, `Permanent` and `IsPermanent`.
- `outbox/log`: a minimal `Logger` interface with global `SetLogger` and `DefaultLogger`, backed by
  `log/slog` by default. High-frequency logs go through a window-based `Limiter`.

### Optional integrations (outbox/contrib)

- `otelprop`: writes the traceparent into message headers and restores the parent context on the
  delivery side. Nil context, message and header inputs are handled, and parsing follows W3C forward
  compatibility: versions other than `00` are accepted with extra fields, and reserved flag bits are
  ignored.

### Examples and extras

- `examples/kafkapublisher`, `examples/httppublisher` and `examples/handlerpublisher`: downstream
  adapter examples showing per-message attribution, ID propagation and permanent failure
  classification. `kafkapublisher.New` returns `(*Publisher, error)` and rejects a nil client, and a
  record is dead-lettered only for a `*kerr.Error` with `Retriable=false`; `UnknownServerError` is
  the exception and stays retryable, as do client sentinels and transport errors.
- `examples/workerservice`: the minimal way to attach a `Drainer` to a process lifecycle.
- `deploy/`: docker-compose for MySQL, used by the integration tests.
- `config/`: the writer and drainer defaults as reference YAML (the library does not read them).

### Semantics and limits

- Delivery is at-least-once. Duplicates are expected input, so consumers must be idempotent.
- No ordering is guaranteed, not even with a single instance and `Workers` set to 1. Use `Message.ID`
  to reassemble order on the consumer side when needed.
- The library does not deduplicate, and does not guarantee exactly-once delivery, delivery history or
  exact `scheduled_at` timing. The first delivery is never earlier than the write, retries are driven
  by the library's backoff, and a caller cannot choose a delivery time.
- Latency has a floor of one `IdleInterval` because delivery is polling-only.
- Rows are deleted on success, so table size tracks the current backlog only. Dead letters stay until
  `Requeue` or manual archival.
