# Production Readiness Plan for a Single-Worker Task Queue

## Scope and target guarantees

This plan targets one Flask producer, one Celery worker with concurrency set to
one, one durable task queue, and synchronous task functions. It does not target
RabbitMQ feature parity, clustering, or high availability.

Required guarantees:

- a publish confirmed by the broker survives a broker restart;
- tasks are delivered at least once, never exactly once;
- the worker acknowledges a task only after its business transaction succeeds;
- poison tasks stop retrying and become visible in a dead-letter queue;
- the AMQP and management listeners are not exposed to an untrusted network;
- backup restoration and upgrade rollback are rehearsed, not only documented.

The Flask application must commit a task submission to a transactional outbox
and return its identifier with `202 Accepted`. If an HTTP
request must wait for a task result, result storage remains an application concern
and must not rely on the broker as the source of truth.

## Recommended delivery order

### Phase 1: define the delivery and idempotency contract

Configure the production Celery worker with concurrency one, prefetch one, late
acknowledgement, and rejection on worker loss. Use persistent messages and require
publisher confirms on the producer path.

Recommended Celery settings:

```python
worker_concurrency = 1
worker_prefetch_multiplier = 1
task_acks_late = True
task_acks_on_failure_or_timeout = False
task_reject_on_worker_lost = True
task_soft_time_limit = 270
task_time_limit = 300
worker_enable_remote_control = False
task_serializer = "json"
accept_content = ["json"]
```

Every task must carry a stable `task_id`/idempotency key. The application database
must contain a task execution record with a unique constraint on that key. The
business update and the transition to `succeeded` should share one database
transaction where possible. Calls to external services must forward the same
idempotency key.

Files affected in this repository:

- `docs/clients.md`: production Celery configuration and delivery semantics;
- `scripts/test_celery.py`: late-ack, worker-loss, and duplicate-delivery smoke cases;
- a new `examples/flask_celery/` example, if the application repository is not yet
  available.

Acceptance criteria:

- killing the worker after the business commit but before ACK may cause a duplicate,
  but the business effect occurs only once;
- Flask reports success only after committing the outbox row; an independent
  publisher marks it published only after publisher confirmation;
- a worker never has more than one unacknowledged task.

### Phase 2: implement bounded retries and dead-lettering

Keep task-level retry policy in Celery, including the classification of transient
and permanent errors. Add broker-level protection against worker crash loops and
explicit rejection:

1. Complete support for `x-dead-letter-exchange` and add
   `x-dead-letter-routing-key`.
2. Recognize `x-delivery-limit` for the maximum number of broker deliveries.
3. On `Basic.Nack`/`Basic.Reject` with `requeue=false`, route the message to the
   configured DLX instead of silently settling it.
4. When the delivery limit is exceeded, route the message to the DLX with reason
   `delivery_limit`.
5. Add or update `x-death` metadata with the source queue, reason, count, and time.
6. Move a persistent message from the source queue to the dead-letter queue in one
   BadgerDB transaction. Never acknowledge the source delivery if that transaction
   fails.

For the initial deployment, declare `tasks`, `tasks.dlx`, and `tasks.failed` as
durable entities. Start with a delivery limit of five. Do not implement delayed
queues in the first release; Celery owns application retry/backoff.

Files affected:

- `internal/broker/broker.go`: dead-letter routing and delivery-limit policy;
- `internal/storage/storage.go`: atomic persistent move operation;
- `internal/amqp/types.go`: safe header mutation helpers if required;
- `internal/broker/broker_e2e_test.go` and `internal/storage/storage_test.go`;
- `docs/clients.md` and `docs/operations.md`.

Acceptance criteria:

- explicit reject, exhausted delivery limit, broker restart during redelivery, and
  dead-letter storage failure are covered by tests;
- every source message is in exactly one of these states after recovery: ready,
  in-flight, acknowledged, or present in the DLQ;
- a dead-lettered persistent message survives restart with its headers intact.

### Phase 3: add deterministic failure testing

Create one repeatable Docker-based fault suite and extend the Go state-transition
tests. The suite should publish numbered, confirmed persistent messages and compare
the final set of task identifiers against the confirmed set.

Scenarios:

- terminate the worker before processing, during processing, and immediately after
  its business commit;
- terminate the broker with `SIGKILL` during publish, delivery, and ACK;
- restart only the broker, only the worker, and both in either order;
- disconnect the AMQP socket during confirmation and acknowledgement;
- fill the data volume until writes fail;
- corrupt a copied test database and confirm clean startup failure;
- repeat each timing-sensitive scenario enough times to expose race windows.

Files affected:

- extend `scripts/test_restart.py` and `scripts/test_redelivery.py`;
- add `scripts/test_faults.py` and a dedicated Docker Compose test file;
- extend `internal/broker/broker_e2e_test.go` and `internal/channel/channel_test.go`.

Acceptance criteria:

- no confirmed task disappears;
- duplicates are identified and suppressed by the application idempotency record;
- unconfirmed publishes may be retried safely;
- the race detector and the complete fault suite pass repeatedly.

### Phase 4: secure the deployment boundary

For the first production release, prefer network isolation over implementing native
TLS in the broker:

- place Flask, the worker, and warrenmq on one private container or host network;
- do not publish port 5672 outside that network;
- bind the management API to loopback or a separate administration network;
- load credentials from secrets, not committed YAML files;
- firewall both ports and allow only the producer, worker, and monitoring host;
- use a VPN or a TLS proxy if traffic must cross hosts.

Native TLS/mTLS should be a separate follow-up only if the deployment cannot provide
an equivalent trusted transport.

Files affected:

- `docker/docker-compose.yml` and deployment-specific Compose manifests;
- `internal/config/config.go` only if secret-file settings are added;
- `docs/operations.md` and configuration examples.

Acceptance criteria:

- AMQP and management ports are unreachable from outside the trusted network;
- invalid credentials fail for AMQP, management API, and metrics;
- deployed configuration contains no default or repository-stored password;
- a network scan and an unauthorized connection test are part of release checks.

### Phase 5: extend monitoring and alerts

Keep `/healthz` as liveness and add `/readyz` that checks broker initialization,
storage readability, and available disk space without mutating queue state.

Add Prometheus metrics:

- ready, in-flight, and consumer gauges per queue;
- age of the oldest ready message per queue;
- published, confirmed, delivered, acknowledged, rejected, requeued, redelivered,
  and dead-lettered counters;
- storage operation failures and AMQP authentication failures;
- process start time and storage size/free-space gauges.

Initial alerts:

- consumer count differs from one for more than two minutes;
- oldest ready task exceeds the task SLA;
- dead-letter queue is non-empty;
- any storage failure occurs;
- free disk space falls below 20%;
- broker readiness fails or restart count increases.

Files affected:

- `internal/broker/broker.go`: counters and queue age snapshots;
- `internal/storage/storage.go`: safe storage health/stat APIs;
- `internal/api/api.go` and `internal/api/api_test.go`;
- `docs/operations.md`: scrape and alert examples.

Acceptance criteria:

- each alert is triggered deliberately in a test environment;
- queue backlog, stuck work, crash loops, DLQ growth, and disk pressure are visible
  without reading logs;
- metric labels have bounded cardinality.

### Phase 6: run soak and capacity tests

Run a 24-hour qualification test first and a 72-hour release test after all other
phases pass. Use realistic payload sizes and task durations, not only maximum
throughput. Keep `storage.sync_writes=true`.

The workload should include normal tasks, controlled transient failures, permanent
failures, worker restarts, broker restarts, and periodic backup operations. Record
memory, goroutines, disk growth, queue age, retry counts, DLQ count, and end-to-end
latency.

Release thresholds:

- zero missing confirmed task identifiers;
- zero duplicate business effects;
- no unbounded memory, goroutine, or disk growth;
- all permanent failures reach the DLQ within the configured delivery limit;
- backlog returns to zero after every injected outage;
- p99 enqueue and completion latency remain within the application's agreed SLA.

Files affected:

- extend `loadtest/bench.py` with duration, realistic task delay, and periodic JSON
  snapshots;
- add `scripts/soak.py` and a results template under `loadtest/`;
- document the exact environment and configuration with every result.

### Phase 7: automate backup, restore, and upgrade rehearsal

Use a cold backup for the first production release because it is simple and has a
clear consistency boundary:

1. stop Flask task publication or put the application into maintenance mode;
2. wait until the queue and in-flight count reach zero, or record the expected task
   identifiers;
3. stop the broker cleanly;
4. archive the BadgerDB directory with broker version, schema version, timestamp,
   and a SHA-256 checksum;
5. restart the broker and resume publication;
6. restore the backup into a disposable environment and run integrity checks.

Add guarded backup and restore scripts. Restore must validate the destination,
manifest, checksum, schema version, and empty target before replacing any data.
Encrypt backups outside the host and apply a documented retention policy.

Files affected:

- add `scripts/backup.sh`, `scripts/restore.sh`, and `scripts/verify_backup.sh`;
- add a read-only schema/status command or management endpoint if necessary;
- update `docs/operations.md` with recovery-time and recovery-point procedures.

Acceptance criteria:

- a scheduled restore drill recreates queues and every expected persistent task;
- a pre-upgrade backup can be restored after a failed binary/schema upgrade;
- checksum corruption and incompatible schema versions fail before startup;
- the measured recovery time meets the agreed recovery-time objective.

## Release gates

The deployment is ready only when all of the following pass on Go 1.25:

```bash
go test ./...
go test -race ./...
go vet ./...
```

In addition, the Pika and Celery smoke tests, fault suite, 24-hour soak test,
72-hour release soak test, security checks, alert drills, and backup restore drill
must pass. Store the reports with the broker version, commit, configuration, host
details, and `sync_writes` value.

## Suggested milestones

- Milestone A (application safety): Phase 1.
- Milestone B (bounded failure handling): Phases 2 and 3.
- Milestone C (production operations): Phases 4, 5, and 7.
- Milestone D (release qualification): Phase 6 and all release gates.

For one experienced engineer, a realistic implementation estimate is four to six
weeks plus the 72-hour qualification window. Application-side idempotency may take
additional time depending on the business transaction and external integrations.
