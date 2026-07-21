# Changelog

All notable changes to warrenmq are documented in this file.

## [0.2.0] - 2026-07-21

Version 0.2.0 focuses on message safety, AMQP delivery semantics, operational
security, and a reproducible Go 1.25 build.

### Added

- Publisher confirms through `Confirm.Select` with positive and negative
  confirmations tied to the publish result.
- Functional `Basic.Qos` prefetch limits for channel-global and per-consumer
  modes.
- Functional `Basic.Recover` support for requeue and same-consumer redelivery.
- AMQP PLAIN credential and virtual-host validation.
- HTTP Basic authentication for the management API and Prometheus metrics.
- In-flight message metrics and queue API visibility.
- Storage schema migration from 0.1.0 to 0.2.0.
- Unit and end-to-end coverage for storage, settlement, redelivery, confirms,
  QoS, authentication, and management API authorization.
- Restart and consumer-disconnect smoke tests.
- A production-readiness plan for the single-producer/single-worker use case.

### Changed

- The supported and declared Go toolchain is Go 1.25.
- Persistent multi-queue publication is now one atomic BadgerDB transaction.
- Persistent payloads use reference counting, so settling one routed copy does
  not remove copies owned by other queues.
- Message identifiers are allocated from a persistent global sequence.
- Delivery state is tracked as ready, in-flight, settled, or requeued and is
  reconstructed safely after restart.
- Manual ACK, NACK, Reject, consumer disconnect, and channel close now settle or
  requeue the correct delivery.
- BadgerDB synchronous writes are enabled by default through
  `storage.sync_writes: true`.
- AMQP and management listeners bind to loopback by default.
- Destructive management operations require the correct HTTP method.
- The Docker image uses Go 1.25, a dedicated container configuration, and a
  writable data volume for the non-root runtime user.
- The load-test URL encodes the default virtual host as `%2F` and supplies the
  required test credentials.

### Fixed

- Unacknowledged messages can no longer remain unavailable until broker restart
  after a consumer disconnect.
- NACK with requeue returns the message to both persistent and in-memory ready
  state.
- ACK and purge no longer delete a shared fanout payload prematurely.
- Publish errors are no longer suppressed after partial queue routing.
- Message IDs no longer collide after broker restart.
- Management queue purge can no longer be triggered with `GET`.
- AMQP handshake payloads containing credentials are no longer logged.

### Verification

- `go test ./...`
- `go test -race ./...`
- `go vet ./...`
- Pika publish, publisher-confirm, consume, and manual-ACK smoke test
- Persistent-message broker-restart smoke test
- Consumer-disconnect redelivery smoke test
- Docker build and authenticated management API smoke test
- Strict-durability load test: 10,000 durable 64-byte messages, one producer,
  one consumer — 4,424 publish msg/s, 2,942 consume msg/s, 88.06 ms average
  end-to-end latency, and 143.86 ms p99 latency

### Known limitations

- Single node only; no replication or high availability.
- Native TLS is not implemented.
- Message TTL and queue expiry are parsed but not actively reaped.
- Ready queues remain FIFO; strict priority ordering is not implemented.
- Bounded retries and dead-letter routing remain planned for a later release.

## [0.1.0]

- Initial AMQP 0.9.1 broker implementation.
- Basic exchanges, queues, routing, BadgerDB persistence, management API,
  Docker packaging, and Celery/Pika client support.
