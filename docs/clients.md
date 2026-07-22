# warrenmq — Client Guide

How to use a running **warrenmq** broker from application code: publishing
and consuming messages with `pika`, `aio-pika` and Celery/kombu.

For operating the broker itself, see [`docs/operations.md`](operations.md).

---

## Connection string

```
amqp://<user>:<password>@<host>:<port>/<vhost>
```

Defaults shipped by warrenmq:

```
amqp://guest:guest@localhost:5672/%2F
```

warrenmq validates the configured PLAIN credentials and virtual host. Protect
the plaintext AMQP connection with network isolation or a trusted TLS tunnel
(see [Security](operations.md#authentication--security)).

---

## pika (blocking)

Install: `pip install pika`.

### Publish (durable message)

```python
import pika

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672))
ch = conn.channel()

# declare a durable queue (auto-bound to the default exchange)
ch.queue_declare(queue="tasks", durable=True)

ch.basic_publish(
    exchange="",
    routing_key="tasks",
    body=b'{"x": 1, "y": 2}',
    properties=pika.BasicProperties(
        delivery_mode=2,              # 2 = persistent
        content_type="application/json",
    ),
)
conn.close()
```

### Consume (with manual ACK)

```python
import pika

def on_message(ch, method, properties, body):
    print("got", body)
    ch.basic_ack(method.delivery_tag)

conn = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672))
ch = conn.channel()
ch.queue_declare(queue="tasks", durable=True)
ch.basic_qos(prefetch_count=10)
ch.basic_consume(queue="tasks", on_message_callback=on_message)
ch.start_consuming()
```

### Work-queue pattern (round-robin)

Start several consumers on the same queue; warrenmq dispatches messages
across them in round-robin order.

### Reject and requeue

```python
ch.basic_nack(method.delivery_tag, requeue=True)
# or:
ch.basic_reject(method.delivery_tag, requeue=True)
```

---

## aio-pika (async)

Install: `pip install aio-pika`.

```python
import asyncio
import aio_pika

async def main():
    conn = await aio_pika.connect("amqp://guest:guest@localhost:5672/%2F")
    async with conn:
        ch = await conn.channel()
        q = await ch.declare_queue("tasks", durable=True)

        await ch.default_exchange.publish(
            aio_pika.Message(
                body=b"hello",
                delivery_mode=aio_pika.DeliveryMode.PERSISTENT,
            ),
            routing_key="tasks",
        )

        async with q.iterator() as queue_iter:
            async for msg in queue_iter:
                async with msg.process():
                    print("got", msg.body)

asyncio.run(main())
```

---

## Celery

warrenmq supports Celery's AMQP transport for the documented single-worker
profile. Default pidbox and RPC-result queues use TTL extensions that version
0.3.0 rejects.

Install: `pip install celery`.

### Define tasks

`myapp.py`:

```python
from celery import Celery

app = Celery("myapp", broker="amqp://guest:guest@localhost:5672/%2F")
app.conf.worker_enable_remote_control = False

@app.task
def add(x, y):
    return x + y
```

### Start a worker

```bash
celery -A myapp worker --loglevel=info --concurrency=1 --without-mingle --without-gossip
```

Run from the directory where `myapp.py` lives, or set `PYTHONPATH`:

```bash
PYTHONPATH=. celery -A myapp worker --loglevel=info --without-mingle --without-gossip
```

### Send a task and read the result

```python
from myapp import add
add.delay(2, 3)
```

### Notes

- The Celery worker declares a `celery` exchange (direct) and a `celery`
  queue, bound with routing key `celery`.
- Store results in the application database or an external result backend.
  The Celery `rpc://` backend relies on queue expiry and is not supported.
- For `--concurrency>1` use the prefork pool (`-P prefork`, the default);
  on macOS development machines `-P solo` is often easiest for debugging.

### Production single-worker settings

Use concurrency one, prefetch one, late acknowledgement, rejection on worker
loss, persistent JSON messages, and publisher confirms. Application failures
should use Celery retry/backoff; broker redelivery is reserved for worker loss
and bounded by `x-delivery-limit`.

```python
app.conf.update(
    worker_concurrency=1,
    worker_enable_remote_control=False,
    worker_prefetch_multiplier=1,
    task_acks_late=True,
    task_acks_on_failure_or_timeout=False,
    task_reject_on_worker_lost=True,
    task_soft_time_limit=270,
    task_time_limit=300,
    task_default_delivery_mode="persistent",
    task_serializer="json",
    accept_content=["json"],
    broker_transport_options={"confirm_publish": True},
)
```

Start this profile with `--without-mingle --without-gossip`. Celery's default
pidbox reply queues use `x-message-ttl`, which warrenmq 0.3.0 intentionally
rejects. These cluster coordination features are unnecessary with one worker.

Every task must carry a stable task ID. Store it under a unique database key
and commit the business effect and `succeeded` execution status in the same
transaction. A redelivery after the commit but before ACK must return the stored
result without repeating the effect. An HTTP producer should first commit the
submission to a transactional outbox, return `202`, and let a separate process
publish it with confirms. This prevents a successful broker publish followed by
an HTTP or application crash from making the submission untraceable. See the complete
[`examples/flask_celery`](../examples/flask_celery/README.md) implementation.

---

## Exchanges and routing

warrenmq supports four exchange types.

| Type | Routing behaviour |
|------|-------------------|
| `direct` | `routing_key == binding_key` |
| `fanout` | ignore routing key, deliver to all bound queues |
| `topic` | wildcard match: `*` = one word, `#` = zero or more words |
| `headers` | match on message headers via `x-match: all\|any` |

### Topic exchange example

```python
ch.exchange_declare(exchange="events", exchange_type="topic", durable=True)
ch.queue_declare(queue="orders", durable=True)
ch.queue_bind(queue="orders", exchange="events", routing_key="order.*")

ch.basic_publish(exchange="events", routing_key="order.created",
                 body=b"...", properties=pika.BasicProperties(delivery_mode=2))
```

### Headers exchange example

```python
ch.exchange_declare(exchange="hdr", exchange_type="headers", durable=True)
ch.queue_declare(queue="q1", durable=True)
ch.queue_bind(queue="q1", exchange="hdr", routing_key="",
              arguments={"x-match": "all", "format": "json"})

ch.basic_publish(exchange="hdr", routing_key="",
                 body=b"...", properties=pika.BasicProperties(
                     delivery_mode=2, headers={"format": "json"}))
```

---

## Dead-letter exchange (DLX)

Declare durable task, dead-letter exchange, and failed queues. An explicit
reject/NACK without requeue uses reason `rejected`; exhausting the delivery
limit uses `delivery_limit`. Both add or update `x-death`.

```python
ch.exchange_declare(exchange="tasks.dlx", exchange_type="direct", durable=True)
ch.queue_declare(queue="tasks.failed", durable=True)
ch.queue_bind(queue="tasks.failed", exchange="tasks.dlx", routing_key="failed")
args = {
    "x-dead-letter-exchange": "tasks.dlx",
    "x-dead-letter-routing-key": "failed",
    "x-delivery-limit": 5,
}
ch.queue_declare(queue="tasks", durable=True, arguments=args)
```

---

## Inspecting the broker from Python

Use the management HTTP API:

```python
import requests
auth = ("management-user", "management-password")
print(requests.get("http://localhost:15672/api/queues", auth=auth).json())
print(requests.get("http://localhost:15672/api/overview", auth=auth).json())
```

Or from the shell:

```bash
curl -u management-user:management-password http://localhost:15672/api/queues | jq
```

---

## Common pitfalls

- **Non-persistent messages are not recovered** after a broker restart. Use
  `delivery_mode=2` (pika) or `aio_pika.DeliveryMode.PERSISTENT` for
  messages that must survive restarts.
- **The default exchange `""` is `direct`** and auto-binds every queue with
  `routing_key = queue_name`. There is no need to bind explicitly when
  publishing to `""`.
- **`exclusive` queues are deleted when their owning connection closes** —
  do not use them for long-lived work queues.
- **Celery requires the task module on `PYTHONPATH`** both for the worker
  and for the producer; otherwise you see "unregistered task" errors.
