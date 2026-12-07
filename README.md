# gorm-outbox

English | [简体中文](README.zh-CN.md)

[![ci](https://github.com/chimixiong/gorm-outbox/actions/workflows/ci.yml/badge.svg)](https://github.com/chimixiong/gorm-outbox/actions/workflows/ci.yml)

Transactional Outbox: business writes and message publishing happen inside **one database
transaction**, and a background Drainer delivers the messages.

It removes the dual-write problem. Write the row first and publish second, and a failed publish loses
the message. Publish first and write second, and a rollback leaves a message pointing at nothing.
Writing the message in the same transaction as the business change means neither "business row
without a message" nor "message without a business row" can happen.

- A table is a queue: one `<name>_outbox` per business flow, claimed with `FOR UPDATE SKIP LOCKED` and
  a lease, so instances collaborate with no coordination
- No middleware dependency: the core packages need only GORM and the standard library; Kafka and HTTP
  are optional adapter examples
- Pure polling: a Drainer polls on `IdleInterval` (and immediately starts the next cycle after a
  fully delivered full batch) and claims what is due; there is no push, webhook or broker wakeup to
  run or to lose

## Installation

```bash
go get github.com/chimixiong/gorm-outbox
```

- Go 1.26+, GORM 1.31.2+, MySQL 8.0+
- The library does not create databases or pools and takes no migration lock: `Writer.Migrate` creates
  the table and its `idx_outbox_claim` index (run it from a release job or a single instance); on
  existing tables GORM `AutoMigrate` adds missing columns and indexes, and also aligns existing column
  types and lengths to the model (for example `varchar(64)` becomes `varchar(128)`), which may trigger
  `ALTER TABLE` on large tables. It does not alter existing index definitions. InnoDB and manual
  column changes remain the caller responsibility

## Semantics first

| Topic | Guarantee |
| --- | --- |
| Delivery | **At-least-once**. Duplicates are expected input, so consumers must be idempotent |
| Ordering | **No ordering at all**, not even with a single instance or `Workers=1` |
| Deduplication | Not done by the library. `Message.ID` is provided (single-table AUTO_INCREMENT: usually increasing, but not guaranteed across primary failover or manual fixes) |
| Wakeups | None. The Drainer polls on `IdleInterval`; idle latency is bounded by one interval, and a fully delivered full batch continues immediately |
| Success | The row is deleted immediately, so table size tracks the current backlog only |
| Failure | Exponential backoff with equal jitter. `Permanent(err)` goes straight to dead letters, as does a retryable failure on the claim that reaches `MaxAttempts` total claims (first delivery included) |
| Dead letters | Kept via `dead_at`, replayed manually with `Writer.Requeue` |
| Not guaranteed | Exactly-once, delivery history, exact `ScheduledAt`, payload agreement with business tables |

When order matters, reassemble on the consumer side with `Message.ID` and an accept-only-newer rule.
When a downstream partition is needed (a Kafka key, for instance), put the key in the payload or
headers and map it inside your own Publisher; the library deliberately has no `msg_key`.

## How it works

```mermaid
flowchart TD
  subgraph WRITE["Producer (business service)"]
    BIZ["Business write"] --> TX["Same database transaction"]
    INSERT["Writer.Insert()<br/>INSERT outbox row"] --> TX
    TX -->|commit| OK["Transaction committed"]
  end

  subgraph DRAIN["Delivery (Drainer)"]
    WAIT["Poll every IdleInterval"] --> CLAIM["Claim<br/>FOR UPDATE SKIP LOCKED<br/>lease + attempts+1"]
    CLAIM --> PUB["Publisher.Publish(ctx, batch)<br/>outside the transaction, per-message results"]
    PUB --> RESULT{"Per-message result"}
    RESULT -->|success| DEL["DELETE<br/>delete on success"]
    RESULT -->|retryable failure| RETRY["RetryLater<br/>attempts fencing + exponential backoff"]
    RESULT -->|Permanent / limit reached| DEAD["DeadLetter<br/>writes dead_at, row kept"]
  end

  OK --> DB[("MySQL<br/>&lt;name&gt;_outbox")]
  INSERT -.-> DB
  DB --> WAIT
  RETRY -. "scheduled_at due" .-> WAIT
  DEAD -. "manual Requeue" .-> WAIT
```

The write side depends on the database only. Delivery-side or downstream failures affect latency,
never silently drop a message; duplicates are absorbed by consumer idempotency.

## 30-second start

```go
package main

import (
	"context"
	"log"
	"time"

	"github.com/chimixiong/gorm-outbox/outbox/drain"
	"github.com/chimixiong/gorm-outbox/outbox/message"
	"github.com/chimixiong/gorm-outbox/outbox/publish"
	"github.com/chimixiong/gorm-outbox/outbox/write"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

func main() {
	db, err := gorm.Open(mysql.Open("user:pass@tcp(127.0.0.1:3306)/app?parseTime=true&loc=Local"), &gorm.Config{})
	if err != nil {
		log.Fatal(err)
	}
	ctx := context.Background()

	// 1. Writer: it binds its own SQL layer from Table, and also owns table creation.
	w, err := write.NewWriter(&write.Config{Table: "orders_outbox"})
	if err != nil {
		log.Fatal(err)
	}

	// Create or upgrade the table (release job or a single instance; there is no migration lock).
	// This example runs as a single process, so it calls Migrate on startup.
	if err := w.Migrate(ctx, db); err != nil {
		log.Fatal(err)
	}

	// 2. Write: must run inside the business transaction.
	err = db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
		// ... business writes ...
		return w.Insert(ctx, tx, message.NewMessage([]byte(`{"order_id":1}`),
			message.WithRoute("order.created"),
		))
	})
	if err != nil {
		log.Fatal(err)
	}

	// 3. Deliver: same shape here, the Drainer binds its own SQL layer from the config.
	// It polls on IdleInterval (1s by default) when idle; lower it if you need tighter latency.
	d, err := drain.NewDrainer(&drain.Config{Table: "orders_outbox", Route: "order.created"}, db,
		publish.PublishFunc(func(ctx context.Context, msgs []*message.Message) []error {
			errs := make([]error, len(msgs))
			for i := range msgs {
				// ... deliver; wrap non-retryable errors with publish.Permanent(err) ...
			}
			return errs
		}),
	)
	if err != nil {
		log.Fatal(err)
	}

	runCtx, cancel := context.WithTimeout(ctx, 24*time.Hour)
	defer cancel()
	if err := d.Run(runCtx); err != nil { // blocks; downstream failures do not make it return
		log.Fatal(err)
	}
}
```

To attach the drainer to a process lifecycle, shut it down with an independent context. `Close` is
idempotent but does not drain the queue: rows without a written-back result still hold their lease and
are picked up by the next process once it expires.

Cancellation is treated as a retryable failure on purpose. Once the batch context is done,
`publish.PublishEach` stops calling the publisher and returns the context error for the remaining
messages, so `Run` writes them back as retries: `attempts` is incremented and `scheduled_at` moves one
backoff step into the future. This is intended, because those messages were never confirmed delivered.
The practical consequence is that every graceful shutdown costs one `attempts` increment and one
backoff step for the in-flight batch. Shutdown-heavy deployments (frequent rolling restarts, or short
`BackoffBase`) climb toward `MaxAttempts` faster than steady state, so plan `MaxAttempts` accordingly.
`last_error` will read `context canceled` for rows interrupted this way.

```go
errCh := make(chan error, 1)
go func() { errCh <- d.Run(ctx) }()
<-ctx.Done()

closeCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
defer cancel()
_ = d.Close(closeCtx)
```

Runnable examples:

- [`examples/httppublisher`](examples/httppublisher): HTTP endpoint adapter (4xx is permanent except 408/425/429)
- [`examples/handlerpublisher`](examples/handlerpublisher): in-process handler dispatch
- [`examples/kafkapublisher`](examples/kafkapublisher): franz-go adapter (per-message attribution, ID propagation)
- [`examples/workerservice`](examples/workerservice): attaching a Drainer to a process lifecycle in about 25 lines

## Data model

One `<name>_outbox` table per business flow, always with the same columns and indexes:

| Column | Meaning |
| --- | --- |
| `id` | Auto-increment; consumers can use it to reassemble order |
| `route` | Destination, opaque to the library; one Drainer matches exactly one value |
| `payload` / `headers` | Message body / headers (JSON) |
| `attempts` | Claim count, crashes included; drives backoff and dead letters |
| `scheduled_at` | Next eligible time; the first value comes from the database default, a future value means backing off |
| `locked_until` | Claim lease; expires on its own after a crash |
| `last_error` | Most recent failure, truncated to 512 characters |
| `dead_at` | Dead letter marker; dead rows get `scheduled_at` pushed 100 years ahead via the database clock |
| `created_at` / `updated_at` | Row timestamps. Both come from the application clock on insert (GORM autotime); every claim and writeback then overwrites `updated_at` with the database clock (`NOW(3)`), so the two columns can disagree when clocks drift. Neither is used for delivery decisions, and neither should drive alerting |

The index is `idx_outbox_claim(route, dead_at, scheduled_at)`; time columns use `datetime(3)`.
`Migrate` creates the index on new tables and adds it when it is missing on an existing table; GORM
`AutoMigrate` also aligns existing column types and lengths to the model, so expect `ALTER TABLE` on
old tables. It does not alter an existing index definition. Rebuild old indexes and drop the legacy
`idx_outbox_dead` manually.

Table name rules: it must end with `_outbox`, match `^[a-z][a-z0-9_]{0,63}$` and stay within 64 characters.
`NewWriter` and `NewDrainer` validate it at construction; `Migrate` and `Requeue` reuse the already-bound table.

`route` is compared with the column collation, normally inherited from the database default
(`utf8mb4_0900_ai_ci` on MySQL 8; check `SHOW FULL COLUMNS` if the table was created by hand): case
variants are the same route, while trailing spaces depend on the collation's `PAD_ATTRIBUTE`
(`NO PAD` collations treat them as different). The write side does not normalize routes, so use one
spelling per flow.

## API cheatsheet

| Purpose | Symbols |
| --- | --- |
| Schema | `Writer.Migrate(ctx, db)` |
| Write | `write.NewWriter`, `message.NewMessage` with `WithRoute/WithHeader/WithHeaders`, `Insert` |
| Deliver | `drain.NewDrainer`, `Run`/`Close` |
| Operate | `Writer.Requeue` to replay dead letters |
| Adapt | `publish.Publisher`, `PublishFunc`, `PublishEach`, `Permanent`/`IsPermanent` |
| Logging | `log.Logger`, `log.SetLogger` |
| Tracing | `contrib/otelprop` |

## Configuration defaults

`write.Config.Validate()` and `drain.Config.Validate()` fill in defaults and validate, and both run
again at construction. Each config declares its own `Table`, validated by its SQL layer when the writer
or drainer is built.

Ordinary settings live in `Config`; there are no dependency-injection options.

The same defaults are listed as YAML for easy comparison: [`config/writer.yaml`](config/writer.yaml)
and [`config/drainer.yaml`](config/drainer.yaml). The library does not read these files.

| Field | Default | Notes |
| --- | --- | --- |
| `MaxPayload` (`write.Config`) | 65535 bytes | Per-message payload limit; capped by the MySQL `BLOB` column |
| `StoreLogInterval` (`drain.Config`) | 10s | Rate limit window for database errors |
| `PublishLogInterval` (`drain.Config`) | 10s | Sampling window for per-message publish failure logs; every failure attempts a log, the window gates them |
| `Workers` | 2 | Concurrent cycles, 1 to 100 |
| `BatchSize` | 200 | Rows claimed per cycle, 1 to 1000 |
| `IdleInterval` | 1s | Poll interval when a cycle claims fewer than `BatchSize` rows (including no backlog); a fully delivered full batch continues immediately |
| `ErrorInterval` | 1s | Backoff after a failed claim |
| `MinRetryInterval` | 25ms | Minimum gap when a full batch had failures |
| `Lease` | 60s | Must be greater than `PublishTimeout + WritebackTimeout` |
| `PublishTimeout` | 30s | Per-batch context deadline (best effort), must be greater than 0 |
| `WritebackTimeout` | 10s | Per-batch writeback budget; detached from `Run` cancellation, must be greater than 0 |
| `MaxAttempts` | 30 | Total claims including the first delivery; a failed delivery at that count moves the message to dead letters. Must be in `[1, 1000]` |
| `BackoffBase` / `BackoffMax` | 1s / 30s | Equal jitter lands in `[d/2, d)`. `BackoffBase` must be at least 1ms, the `datetime(3)` resolution |


## Misuse checklist

| Misuse | Consequence | Caught |
| --- | --- | --- |
| `Insert(ctx, db, msg)` with a plain db | Fails fast; the check cannot spot a transaction from another DB instance, which still writes a ghost message: committed while the business row rolls back | `nil` and non-transaction handles are rejected; pass the `tx` from `db.Transaction` (PrepareStmt supported) |
| `Insert` with a transaction from another database instance | No cross-database atomicity; the message can commit independently | No; same-database atomicity is the caller responsibility |
| `Insert` after the transaction committed | Back to dual writes; a database success with an outbox failure loses the message | No, code review only |
| `write.Config.Table` differs from `drain.Config.Table` | Writing table A while the Drainer watches table B, nothing is delivered | No, compare Writer/Drainer startup logs (both print `table`) |
| `Message.Route` differs from `Config.Route` | Never delivered, unless the two values compare equal under the column collation (case variants on a `_ci` collation) | No, startup logs plus `SELECT DISTINCT route` |
| Stuffing large blobs into the payload | Table bloat and permanent downstream failures | Yes, the write side rejects it |
| Using `Claim` for inspection | Takes leases and burns `attempts`, disturbing delivery | No, use operational SQL |
| Clearing the outbox by hand to roll back | Undelivered messages are lost | No, stop the Drainer instead |

## Operations

### What to alert on

Alert on `due_age_seconds` (how long the oldest due row without an active lease has waited, from the query below); treat
`pending_due` as secondary. **Do not alert on the total row count or the oldest created time**: they
include future rows that are merely backing off, so the alert stays high forever.

Do not rely on `locked` alone: leases expire after `Lease`, so `locked` falls back to 0 while the
blocked batch is still unpublished. The durable signal is `due_age_seconds` rising while `attempts`
stops increasing on the backlog and the process is alive: workers are blocked inside `Publish`, and Go
cannot kill that goroutine, so treat it as an adapter incident (timeouts, blocking SDK calls).

### Cross-table inspection

```sql
SELECT 'orders_outbox' AS tbl,
       COUNT(*) AS pending_due,
       TIMESTAMPDIFF(SECOND,
         MIN(CASE WHEN locked_until IS NULL OR locked_until <= NOW(3) THEN scheduled_at END),
         NOW(3)) AS due_age_seconds,
       MAX(attempts) AS max_attempts,
       COALESCE(SUM(locked_until > NOW(3)), 0) AS locked
  FROM orders_outbox WHERE dead_at IS NULL AND scheduled_at <= NOW(3);
```

For several tables, `UNION ALL` a copy per table, or run this once per table from your monitoring.

### Handling dead letters

```sql
SELECT id, route, attempts, last_error FROM orders_outbox WHERE dead_at IS NOT NULL;

-- Replay once the root cause is fixed (equivalent to Writer.Requeue)
UPDATE orders_outbox
   SET dead_at = NULL, attempts = 0, scheduled_at = NOW(3),
       locked_until = NULL, last_error = NULL, updated_at = NOW(3)
 WHERE id = ?
   AND dead_at IS NOT NULL
   AND locked_until IS NULL;
```

If the payload itself is invalid, do not replay it: fix the business data and write a new message from
the business side.

Dead letters are kept forever unless you remove them. For retention, archive and delete old rows in
small batches, for example:

```sql
DELETE FROM orders_outbox
 WHERE dead_at IS NOT NULL
   AND dead_at < NOW() - INTERVAL 30 DAY
 LIMIT 1000;
```

Run this on a schedule with a retention period that matches your audit requirements. The library does
not expose a purge API.

### Restarts and attempts

Every claim followed by a process crash increments `attempts`. A rolling deploy costs a handful of
increments; a crash loop can push healthy messages into dead letters. Stabilize the process first,
raise `MaxAttempts` temporarily if needed, then `Requeue` the dead letters.

### Time zone and DSN

The DSN must set `parseTime=true`, and `loc` should match the MySQL session time zone. The first
`scheduled_at` comes from the database default and does not rely on the application clock, but reading
`scheduled_at` still parses it with `loc`, so a mismatch shifts the alerting numbers and log
timestamps. Delivery details are in [`deploy/README.md`](deploy/README.md).

## FAQ

**Why isn't latency zero?** When a worker is idle it waits `IdleInterval` (1s by default) before
its next claim, so a message that arrives after the last empty claim waits up to one interval. A full
batch that is fully delivered goes straight into the next cycle. There is no wakeup path: lower
`IdleInterval` for tighter idle latency, at the cost of more empty claims.

**Why do I see duplicates?** That is at-least-once at work: a successful publish with a failed delete,
an expired lease, or a crash right after publishing all cause a re-delivery. Make the consumer
idempotent on `Message.ID`.

**Can it preserve order?** No, not even with `Workers=1`. Reassemble on the consumer side with
`Message.ID` when you need order.

**How large does the table get?** It tracks the current backlog only, because rows are deleted on
success. Dead letters stay until you `Requeue` or archive them.

**Can I use PostgreSQL?** No. The SQL is MySQL-specific (`FOR UPDATE SKIP LOCKED`, `DATE_ADD`, `NOW(3)`),
so a non-MySQL connection fails when a MySQL-specific statement runs.

**Can I schedule a message for later, or get the inserted ID?** No. The write side neither accepts
`ScheduledAt` nor returns the generated ID; `scheduled_at` is reserved for retry backoff. Delay work
outside the outbox or use a separate scheduling table; to find the row later, store correlation data
in the payload or headers.

## Known trade-offs

- MySQL only: no dialect abstraction. Non-MySQL connections fail when a MySQL-specific statement runs.
- `Migrate` takes no migration lock and is not purely additive: `AutoMigrate` also aligns existing
  column types and lengths, so run it from a single place and review `ALTER TABLE` impact on large
  tables.
- One Drainer per route: start one Drainer per route value; several instances may share the same
  `(table, route)` because claims are guarded by `FOR UPDATE SKIP LOCKED` and leases.
- Rows are deleted on success, so there is no delivery history.
- `PublishTimeout` is best effort and only works when the Publisher returns within it; duplicate
  protection comes from the lease plus the `attempts` fence. A Publisher that ignores the deadline
  blocks its worker indefinitely: Go cannot kill the goroutine, and `Close` can only wait for its own
  ctx.
- `WritebackTimeout` bounds writeback after cancellation. The claim window covers publish plus
  writeback, so `Validate` requires `Lease > PublishTimeout + WritebackTimeout`.
- Dead-only queries and cleanup scan by `dead_at` without a dedicated index; run cleanup in small batches.
- A batch holds at most `BatchSize` times `MaxPayload` payload bytes. With defaults that is about 13 MiB per
  worker, but `BatchSize=1000` can reach 65 MiB. Reduce `BatchSize`/`MaxPayload` or store large objects
  elsewhere when memory is tight.
- `headers` is trusted as written by `Writer.Insert`. A manually corrupted row (for example invalid
  `headers` JSON) makes `Claim` fail for the whole batch, so the route stalls forever: `attempts` is
  only incremented after a successful claim, so the bad row never reaches `MaxAttempts` or dead
  letters. Isolate it by setting `dead_at` on that row by id. The library does not validate or repair
  user-modified rows.

## Development and testing

```bash
make check                                       # build, gofmt, lint (includes govet), vuln, unit tests
make test                                        # unit tests only, no database needed
OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local' \
  make test-integration                          # integration tests with -race (MySQL must be running)
```

`make lint` runs `golangci-lint`; `make vuln` runs `govulncheck`. Integration tests skip themselves
when `OUTBOX_TEST_DSN` is unset. Local setup, benchmarks, repository layout and the package graph live
in [`CONTRIBUTING.md`](CONTRIBUTING.md).

## License

MIT, see [`LICENSE`](LICENSE).
