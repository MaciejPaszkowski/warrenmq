# Reliability and Security Repair Plan

## Implementation status

The 0.2.0 implementation completes the P0 scope of this plan:

- Go 1.25 is the declared and tested toolchain.
- Storage schema v2 provides atomic multi-target publish, payload reference
  counting, persistent message IDs, and v1 migration.
- Manual settlement, immediate requeue, disconnect/restart redelivery, delivery
  attempts, and redelivery flags are implemented.
- Per-consumer and channel-global prefetch, both Basic.Recover modes, and
  publisher confirms are implemented.
- Synchronous writes are enabled by default.
- AMQP PLAIN credentials and virtual hosts are validated without logging
  handshake payloads.
- The management API requires separate authentication, enforces HTTP methods,
  uses timeouts, and defaults to loopback.
- Regression and race tests cover the critical data-safety paths.

Native TLS, replication/HA, TTL reaping, and strict priority ordering remain
explicit product limitations rather than part of the 0.2.0 repair scope.

## Audit conclusion

The current implementation is not production-ready. The binding matchers for
direct, fanout, and topic exchanges are sound, but the delivery lifecycle,
persistent multi-queue ownership, publisher confirms, QoS, authentication,
management authorization, and strict durability guarantees are incomplete.

Confirmed critical defects include:

- Manual ACK, NACK, and Reject cannot settle deliveries because
  `Channel.TrackUnacked` is never called.
- Requeue updates BadgerDB but does not return the entry to the in-memory ready
  queue.
- Consumer disconnect does not redeliver an unacknowledged message without a
  broker restart.
- A persistent payload is shared by all target queues, while settling or
  purging one queue deletes that global payload.
- Multi-target publish uses separate writes, suppresses enqueue errors, and can
  report success after a partial publish.
- The in-process message ID counter restarts at zero and can collide with
  persisted messages.
- `Basic.Qos`, `Basic.Recover`, and publisher confirms acknowledge protocol
  methods without implementing their semantics.
- PLAIN credentials and virtual hosts are not validated, and handshake payloads
  can expose credentials in debug logs.
- The management API has no authentication; any HTTP method can currently
  trigger the purge path.
- BadgerDB always uses asynchronous writes, while the configured sync interval
  is unused.

## Target architecture

Use a queue entry `(queue, sequence)` as the unit of delivery lifecycle. Keep an
immutable shared persistent payload with a durable reference count. Each target
queue owns one index entry, and settling an entry atomically deletes only that
index and decrements the payload reference count. Delete the payload only when
the reference count reaches zero.

Maintain exactly two runtime collections per queue: ordered `ready` entries and
an `inFlight` map. A channel maps delivery tags to prepared or active receipts.
Before writing the first delivery frame, reserve QoS credit, allocate the tag,
register the receipt, and persist the in-flight transition. Roll back the whole
reservation on a write failure. Never call broker or storage code while holding
the channel mutex.

## Phase 0: contract tests

Priority: P0.

Files:

- `internal/broker/broker_e2e_test.go`
- `internal/channel/channel_test.go`
- `internal/connection/connection_test.go`
- `internal/storage/storage_test.go`
- `internal/api/api_test.go`

Add failing tests for manual and multiple ACK, NACK and Reject outcomes,
consumer disconnect, broker restart, delivery write failures, redelivery flags,
fanout payload independence, QoS, Recover, confirms, authentication, and HTTP
method safety. Use a barrier-controlled fake writer to exercise delivery versus
ACK and close races.

## Phase 1: storage schema v2 and atomic publish

Priority: P0.

Files:

- `internal/storage/storage.go`
- `internal/broker/broker.go`
- `cmd/mqserver/main.go`

Changes:

1. Add a durable payload reference count and persistent global message ID.
2. Replace per-target `NextSeq` and `SaveMessage` calls with one transactional
   `PublishPersistent` operation that allocates all queue sequences, stores the
   payload once, and stores every target index atomically.
3. Return errors from publish and settlement paths instead of logging and
   suppressing them.
4. Add transactional operations for mark-in-flight, requeue, settle, purge, and
   queue deletion. Every index removal must decrement the payload reference.
5. Validate the target count and transaction size before writing; reject a
   publish that cannot fit atomically.
6. Stop overwriting the schema version at startup. Add an idempotent offline
   migration from v1 to v2 that computes reference counts from indexes, sets the
   global message ID above the maximum existing ID, removes unreferenced
   payloads, and rejects indexes whose payload is missing.

Acceptance requires atomic failure across multiple targets, payload survival in
the second fanout queue after ACK/purge/delete of the first, collision-free
restart, and repeatable migration with a dry-run validator.

## Phase 2: delivery lifecycle and settlement

Priority: P0.

Files:

- `internal/broker/broker.go`
- `internal/channel/channel.go`
- `internal/connection/connection.go`

Changes:

1. Replace `NextDeliveryTag` plus optional tracking with prepared/active receipt
   APIs and explicit `ready -> preparing -> in-flight -> settled/requeued`
   transitions.
2. Dispatch one credit-eligible entry at a time instead of clearing the entire
   ready slice.
3. Persist the in-flight transition and register the receipt before sending the
   first frame. Abort and requeue on any delivery write error.
4. Settle `NoAck` deliveries only after all frames are written successfully.
5. Make ACK, NACK, Reject, channel close, and connection close operate on a
   snapshot of receipts and return storage errors.
6. Implement `multiple=true`, including delivery tag zero meaning all
   outstanding deliveries. Reject unknown tags with the correct channel error.
7. Preserve and increment delivery attempts. Derive `redelivered` from the
   attempt count and retain it across requeue and broker recovery.

Acceptance requires immediate redelivery after consumer failure, redelivery
after restart, no return after a durable ACK, no loss on frame-write failure,
and clean `go test -race` results.

## Phase 3: QoS and Basic.Recover

Priority: P0/P1.

Files:

- `internal/channel/channel.go`
- `internal/broker/broker.go`
- `internal/connection/connection.go`
- `internal/amqp/constants.go`
- `internal/amqp/encode.go`

Store and enforce prefetch credit; zero means unlimited and `NoAck` does not
consume credit. Release credit on every settlement, recovery, and close path.
Add `Basic.RecoverOk`. Implement requeue recovery atomically and redeliver active
receipts to their original consumer when recovery is requested without requeue.
Return an explicit protocol error for unsupported non-zero prefetch-size rather
than pretending it was accepted.

Acceptance includes 1,000 queued messages with prefetch one and never more than
one outstanding manual-ACK delivery.

## Phase 4: publisher confirms and durability boundary

Priority: P0.

Files:

- `internal/channel/channel.go`
- `internal/connection/connection.go`
- `internal/broker/broker.go`
- `internal/storage/storage.go`
- `internal/config/config.go`
- `configs/mqserver.yaml`

Enable confirm mode on `Confirm.Select`, respect `NoWait`, and allocate a
channel-local sequence for every subsequent publish. Send `Basic.Ack` only after
the entire routed publish succeeds; send `Basic.Nack` for a recoverable storage
failure. A persistent publish to durable queues must not be confirmed before the
single Badger transaction reaches its configured durability boundary.

Replace the unused sync interval with an explicit `storage.sync_writes` option,
defaulting to true. Async mode must be clearly documented as lacking power-loss
durability and must not pass the production deployment gate.

Acceptance includes strict-confirm publish followed by immediate SIGKILL and
restart, storage fault injection producing no target indexes, and exact publish
sequence acknowledgements.

## Phase 5: AMQP authentication and safe logging

Priority: P0.

Files:

- `internal/config/config.go`
- `cmd/mqserver/main.go`
- `internal/server/server.go`
- `internal/connection/connection.go`
- `configs/mqserver.yaml`

Pass authentication configuration into every connection. Strictly parse PLAIN,
compare secrets in constant time, reject unsupported mechanisms and virtual
hosts, and remove raw handshake payloads from logs. Support password files and
reject default credentials on a public bind unless the operator explicitly
allows the insecure configuration. Default the listener to loopback. TLS remains
a deployment prerequisite supplied by a trusted tunnel or proxy until native
TLS is implemented.

## Phase 6: management API hardening

Priority: P0.

Files:

- `internal/api/api.go`
- `internal/config/config.go`
- `cmd/mqserver/main.go`
- `cmd/mqcli/main.go`
- `configs/mqserver.yaml`

Add separate management credentials and authentication middleware. Keep only
`GET /healthz` public. Require authentication for API and metrics endpoints.
Validate methods explicitly, return `405` with `Allow`, permit purge only via
POST, and parse queue names as one escaped path segment. Add HTTP header, read,
write, and idle timeouts; default to loopback; gracefully shut down the HTTP
server. Update the CLI without exposing passwords in process arguments.

## Phase 7: documentation, observability, and hardening

Priority: P1/P2.

Files:

- `README.md`
- `docs/operations.md`
- `docs/clients.md`
- `loadtest/README.md`
- `loadtest/RESULTS.md`
- reliability smoke-test scripts

Document at-least-once delivery, exact ACK/NACK, recovery, QoS and confirm
semantics, v2 migration and rollback, and the difference between process-crash
and power-loss durability. Remove feature claims until their acceptance tests
pass. Add metrics for ready, in-flight, redelivery, requeue, publisher NACK,
storage failure, and authentication failure. Re-run benchmarks in strict and
explicit async modes, preserving old results only as historical data.

## Required order and deployment gate

Implementation order:

`contract tests -> storage v2 -> lifecycle -> QoS/Recover -> confirms/durability -> AMQP auth -> management hardening -> documentation`

Do not deploy as a production Celery broker until:

- `go test ./...`, `go test -race ./...`, vet, and client smoke tests pass;
- the storage migration dry-run and backup complete successfully;
- repeated fanout safety, crash redelivery, ACK restart, QoS-one, and strict
  confirm crash tests pass;
- synchronous writes are enabled;
- default credentials are removed and network exposure is restricted;
- management authentication works and GET purge cannot mutate state;
- logs contain no credentials or handshake payloads;
- monitoring covers in-flight work, redelivery, storage failures, auth failures,
  and publisher NACKs;
- rollback restores the v1 backup rather than opening v2 data with the old
  binary.
