# Security Policy

## Supported versions

The library is in 0.x. Security fixes land on the latest release; earlier versions are not maintained.

## Reporting a vulnerability

Do not open a public issue for a vulnerability. Use GitHub private vulnerability reporting:

<https://github.com/chimixiong/gorm-outbox/security/advisories/new>

Include the affected version, a minimal reproduction, and the impact you believe it has (data loss,
duplicate delivery, SQL injection, credential exposure, and so on).

There is no response SLA for this project. The maintainer will confirm the report, agree on a fix and
a disclosure date, and credit the reporter in the advisory unless asked otherwise.

## Scope

In scope: the core packages (`outbox/message`, `outbox/write`, `outbox/drain`, `outbox/publish`,
`outbox/log`, `internal/store`) and `outbox/contrib/otelprop`.

Out of scope: `examples/` and `deploy/` are reference code and local development setup; report issues
there as normal bugs. Vulnerabilities in MySQL, GORM, Kafka clients or OpenTelemetry belong upstream,
but a report showing this library uses them insecurely is in scope.
