# Contributing

English | [简体中文](CONTRIBUTING.zh-CN.md)

Thanks for taking a look. This file covers the parts that would only add noise to the README: local
setup, benchmarks, repository layout, package graph and conventions.

## Local setup

```bash
# 1. Start MySQL
cp deploy/.env.example deploy/.env
docker compose -f deploy/docker-compose.yml up -d

# 2. Build, gofmt, golangci-lint (includes govet), govulncheck and unit tests
make check

# 3. Integration tests with the race detector
export OUTBOX_TEST_DSN='outbox:outbox@tcp(127.0.0.1:3306)/outbox_test?charset=utf8mb4&parseTime=True&loc=Local'
make test-integration

# 4. Benchmarks (needs OUTBOX_TEST_DSN; both benchmarks live in different packages)
make bench
```

The `Makefile` uses `golangci-lint` and `govulncheck` from `PATH`; override them with
`GOLANGCI_LINT=/path/to/golangci-lint` or `GOVULNCHECK=/path/to/govulncheck`. `make test` runs the unit
tests only, and `make lint` / `make vuln` run the two static checks independently. `govulncheck` also
scans the active Go toolchain, so use the latest patch release of Go. Integration tests skip
themselves when `OUTBOX_TEST_DSN` is unset. `outbox/contrib/otelprop` also has a fuzz target:
`go test -fuzz FuzzParseTraceparent -fuzztime 10s ./outbox/contrib/otelprop`. See
[`deploy/README.md`](deploy/README.md) for the compose stack, ports and the time zone requirements of
the DSN.

Reference numbers, for a sense of magnitude only (not an SLA, measured on a local machine against
MySQL 8.4 with 200 iterations):

| Benchmark | Result |
| --- | --- |
| `BenchmarkWriterInsert` (single-row insert, transaction already open) | about 0.33 ms/op |
| `BenchmarkStoreClaim` (200 rows per cycle, SKIP LOCKED plus leases) | about 5.1 ms/op |

## Repository layout

```
outbox/                 core packages (GORM plus the standard library only)
  message/              Message / Header / options
  drain/                Config / Drainer / dispatch
  write/                Config / Writer (in-transaction writes)
  publish/              Publisher / Permanent
  log/                  Logger / SetLogger
  contrib/otelprop/     traceparent and tracestate propagation (otel)
  skills/               skills for AI coding assistants (kept in sync with public API changes)
config/                 reference YAML for the writer and drainer defaults (not loaded by the library)
examples/               kafka / http / handler / lifecycle
internal/store/         Model / Migrate / Store (the only SQL layer, not exported)
internal/testdb/        integration test DSN
deploy/                 docker-compose and config for MySQL
.github/workflows/      CI
.golangci.yml           golangci-lint configuration (used by make lint)
Makefile                local build / fmt / vet / lint / vuln / test targets
```

## Package graph

Compile-time dependencies excluding tests. `A --> B` reads as "A depends on B". The graph is acyclic
and the `outbox` root package only holds documentation.

```mermaid
flowchart TD
  subgraph LEAF["Leaf packages (no internal dependencies)"]
    message["outbox/message<br/>Message / Header"]
    log["outbox/log<br/>Logger / Limiter"]
  end

  publish["outbox/publish<br/>Publisher / Permanent"]
  store["internal/store<br/>Model / Insert / Claim / writeback"]

  write["outbox/write<br/>Writer (write side)"]
  drain["outbox/drain<br/>Drainer (delivery side)"]

  publish --> message
  store --> message

  write --> message
  write --> store
  write --> log

  drain --> message
  drain --> store
  drain --> publish
  drain --> log
```

Optional adapters depend only on contract packages plus a third-party SDK, and nothing in the core
depends on them:

```mermaid
flowchart LR
  message["outbox/message"]
  log["outbox/log"]
  publish["outbox/publish"]
  drain["outbox/drain"]

  otelprop["contrib/otelprop"] --> message
  otelprop --> otel["otel/trace"]

  workerservice["examples/workerservice"] --> drain
  publishers["examples/{kafka,http,handler}publisher"] --> message
  publishers --> publish
```

| Package | Responsibility | Internal deps | External deps |
| --- | --- | --- | --- |
| `outbox/message` | Message / Header / options (pure data) | none | none |
| `outbox/log` | `Logger` interface plus rate-limited logging | none | none |
| `internal/store` | The only SQL layer: `Insert` / `Claim` / writeback; not exported | message | gorm |
| `outbox/publish` | `Publisher` contract plus `Permanent` | message | none |
| `outbox/write` | Write side: `Migrate` / `Insert` / `Requeue` | store, message, log | gorm |
| `outbox/drain` | Delivery side: claim, publish, write back | store, publish, message, log | gorm |
| `outbox/contrib/otelprop` | Injects traceparent and tracestate into headers | message | otel/trace |
| `examples/*publisher` | Downstream adapter examples | message, publish | franz-go, net/http and friends |
| `examples/workerservice` | Attaches a `Drainer` to a process lifecycle | drain | none |
| `internal/testdb` | Integration test DSN lookup | none | gorm, mysql driver |

Layering rules: `message` is the bottom data contract; `internal/store` and `publish` depend on it
one way only; `write` and `drain` are the two entry points, both depending downward on `store` and never
on each other; `contrib/` and `examples/` may depend on contract packages only, so swapping an
implementation means swapping a package.

Claim uses the `(route, dead_at, scheduled_at)` index. If you change the Claim query, run an
`EXPLAIN` against a production-sized table before merging; the plan should use `idx_outbox_claim`,
not scan the whole table.

## Conventions

- Code comments, error messages and log messages are written in Chinese; identifiers, type names and
  terms such as `panic` stay in English. User-facing docs ship in
  English by default, with a `_zh-CN` sibling (`README.md` / `README.zh-CN.md`, `CHANGELOG.md` /
  `CHANGELOG_zh-CN.md`), cross-linked at the top of each file.
- Exported identifiers carry a doc comment that starts with the identifier name. Struct field
  comments sit on the line above the field and start with the field name.
- Comments use plain punctuation only: no arrows, long dashes or emoji.
- `write` and `drain` are the package names; the types are `Writer` and `Drainer`, and prose refers
  to the components by those type names.
- `internal/store` is not part of the public API: `Writer` and `Drainer` each build one `Store` from
  their `Config.Table`. Table creation and dead-letter replay are exposed as `Writer.Migrate`,
  and `Writer.Requeue`.
- Every package's tests must pass without a database (integration tests skip), and the core packages
  must not gain a dependency on `contrib/`; CI enforces the latter by inspecting `go list -deps`.

## CI

`.github/workflows/ci.yml` runs on Go 1.26 and 1.27 against MySQL 8.0 and 8.4 service containers. The
test job runs, in order: a dependency check that keeps `go-redis`, `otel`, `prometheus` and Kafka
clients out of the core packages, a `gofmt -l .` check, `go build ./...`, `go vet ./...`, and
`go test -race -count=1 ./...`. A separate lint job runs `golangci-lint` and `govulncheck`, the same
checks as local `make lint` and `make vuln`.

Versioning follows SemVer, and `CHANGELOG.md` is updated by hand for every release; the full checklist
lives in [`RELEASING.md`](RELEASING.md), and vulnerability reports follow [`SECURITY.md`](SECURITY.md).
