# warrenmq 0.3.0 qualification report

## Candidate

- Qualification date: 2026-07-22
- Base commit: `4a4848793ae4aa0657252001b57166bc598f876e`
- Candidate state: uncommitted changes on branch `0.3.0`
- Toolchain: Go 1.25.0, darwin/arm64
- Host: Darwin arm64
- Durability configuration: `storage.sync_writes: true`

This is an implementation-stage report. It is not a release approval because
the required 24-hour and 72-hour qualification runs have not been performed.

## Passed deterministic gates

- `go test -count=1 -timeout=5m ./...`
- `go test -race -count=1 -timeout=10m ./...`
- `go vet ./...`
- `go build ./...`
- `gofmt -l .` returned no files
- `git diff --check`
- Pika persistent publish, publisher confirm, consume, prefetch one, and ACK
- Consumer disconnect and redelivery
- Persistent reject-to-DLQ with `x-death`
- Persistent message recovery after a graceful broker restart
- Twenty confirmed messages recovered after a broker container `SIGKILL`
- Invalid AMQP credentials rejected
- Unauthenticated management metrics rejected
- Production Compose has no published AMQP port and uses an internal network
- Flask/Celery duplicate task ID produced one committed business effect
- Transactional outbox publication, durable HTTP status, payload-conflict
  rejection, final-failure callback, and terminal-success protection
- Thirteen containerized application tests, with Python resource leaks promoted
  to errors, including terminal-failure redelivery suppression and DLQ archival
- Concurrent `x-max-length` enforcement, negative publisher confirms, capacity
  recovery after storage failure, and source restoration when the DLQ is full
- Clean production Compose startup with both task queues capped at 10,000,
  authenticated outbox metrics, and a healthy single Celery consumer
- A task confirmed while the worker was stopped completed after worker restart
- Deterministic Celery `SIGKILL` inside the business transaction and after its
  commit but before ACK; both recovered with exactly one business effect
- Ordinary task failure routed directly to the DLQ, Celery-managed retry, and
  hard timeout rejected for broker redelivery until the fifth delivery reached
  the DLQ with `x-death` intact and without leaving a durable `running` state
- Broker `SIGKILL` before and after durable publish and ACK commits, including
  delivery before ACK, with no false publisher confirms
- Toxiproxy disconnects during publish, confirm, delivery, and ACK
- Deterministic disk-full pressure with readiness loss, no false confirm, and
  recovery of every message confirmed before the fault
- System bundle backup, checksum and schema verification, atomic two-component
  restore, exact task/status/effect and non-empty backlog comparison, and both
  service restart orders
- Corrupted BadgerDB copy rejected by the broker and bundle tooling without
  modifying the source backup
- Production and local Compose files passed `docker compose config`

The deterministic fault suites are reproducible from the repository root:

```bash
python3 scripts/test_broker_qualification.py
python3 scripts/test_flask_celery_faults.py
python3 scripts/test_system_recovery.py
```

Short fuzz runs passed for frame, method, content-header, field-table, and
field-array decoding. Method fuzzing found and fixed a truncated-bit-field
panic; its failing input is retained as a regression corpus entry. The fixed
decoder then completed more than 3.7 million method inputs in five seconds.

## Not yet qualified

The following release gates remain open and must not be inferred from the
short deterministic suite:

- Runtime secret precedence and credential-log leakage checks inside the
  actual production containers
- Alert firing and recovery drill against Prometheus/Alertmanager
- Rollback drill using the prior binary and a verified pre-migration backup
- 24-hour qualification soak
- A fresh 72-hour final-candidate soak after analysis of the 24-hour result

## Release decision

`0.3.0` must not be fast-forwarded to `main` yet. Run the remaining security,
alert, rollback, and soak gates on a committed candidate. Release requires zero
missing confirmed task IDs, zero duplicate business effects, zero invariant
violations, an empty recovered backlog, and bounded resource growth.
