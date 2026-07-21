# Flask/Celery production pattern

This example demonstrates at-least-once delivery with an idempotent business
transaction. `POST /tasks` returns `202 Accepted` and a stable task identifier.
Clients should provide `Idempotency-Key` or `task_id` when retries must reuse the
same identifier.

The worker runs with concurrency and prefetch set to one, late acknowledgements,
worker-loss rejection, JSON serialization, persistent messages, and publisher
confirms. The unique `task_executions.task_id` key suppresses duplicate effects.
The business row and `succeeded` execution status commit in one SQLite
transaction. A real application should use the same transaction pattern in its
primary database and pass the task ID to idempotent external APIs.

Copy each file under `secrets/` from its `.example` counterpart and replace its
contents, then run from the repository root:

```bash
docker compose -f examples/flask_celery/compose.production.yml up --build
curl -i -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: order-123' \
  -d '{"value":"paid"}' http://127.0.0.1:8000/tasks
```

Port 5672 is not published. Management is available only on loopback. Native
broker TLS is not part of version 0.3.0; use a VPN or trusted TLS proxy whenever
traffic crosses hosts.
