# Flask/Celery production pattern

This example demonstrates at-least-once delivery with a transactional outbox
and an idempotent business transaction. `POST /tasks` commits a submission to
SQLite before returning `202 Accepted`; it does not connect to the broker.
Clients should provide `Idempotency-Key` or `task_id` when retries must reuse the
same identifier. Reusing an identifier with a different payload returns `409
Conflict`, and `GET /tasks/<task_id>` reports the durable execution state.

The outbox publishes pending submissions with publisher confirms and safely
retries an ambiguous publish. The worker runs with concurrency and prefetch set
to one, late acknowledgements, worker-loss rejection, JSON serialization,
persistent messages, and a five-minute hard time limit. The unique
`task_executions.task_id` key suppresses duplicate effects.

Ordinary task exceptions are rejected without requeue and go directly to the
dead-letter queue. Celery-managed retryable exceptions use Celery retry.
Hard-timeout failures are rejected with requeue, so the broker delivery limit
drives the fifth delivery to `tasks.failed`; the DLQ recorder then replaces any
stale `running` state with the final `failed` state.

Remote control, mingle, and gossip are disabled because a one-worker deployment
does not need them and Celery's pidbox reply queues require unsupported TTL.
The business row and `succeeded` execution status commit in one SQLite
transaction. A real application should use the same transaction pattern in its
primary database and pass the task ID to idempotent external APIs.

The `tasks` queue rejects publications above 10,000 ready messages. The HTTP
submission ledger applies the same active-task ceiling and returns `429` with
`Retry-After` instead of accepting unbounded work. Messages are limited to 256
KiB. After five broker deliveries, the outbox reconciler archives the raw
message in `task_failures` and records a final `failed` state from
`tasks.failed` in one database transaction before acknowledging the
dead-letter message.

The example limits `value` to 20,000 characters so Celery's serialized envelope
still fits below the broker's 256 KiB body limit.

Copy each file under `secrets/` from its `.example` counterpart and replace its
contents, then run from the repository root:

```bash
docker compose -f examples/flask_celery/compose.production.yml up --build
curl -i -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-123' \
  -d '{"value":"paid"}' http://127.0.0.1:8000/tasks
curl http://127.0.0.1:8000/tasks/order-123
```

After creating the local secret files, run the deterministic transaction-boundary
worker-loss test with:

```bash
python3 scripts/test_flask_celery_faults.py
```

Port 5672 is not published. Management is available only on loopback. Native
broker TLS is not part of version 0.3.0; use a VPN or trusted TLS proxy whenever
traffic crosses hosts.
