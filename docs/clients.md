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

warrenmq is wire-compatible with Celery's AMQP transport.

Install: `pip install celery`.

### Define tasks

`myapp.py`:

```python
from celery import Celery

app = Celery("myapp", broker="amqp://guest:guest@localhost:5672/%2F",
            backend="rpc://")

@app.task
def add(x, y):
    return x + y
```

### Start a worker

```bash
celery -A myapp worker --loglevel=info --concurrency=4
```

Run from the directory where `myapp.py` lives, or set `PYTHONPATH`:

```bash
PYTHONPATH=. celery -A myapp worker --loglevel=info
```

### Send a task and read the result

```python
from myapp import add
result = add.delay(2, 3)
print(result.get(timeout=10))   # -> 5
```

### Notes

- The Celery worker declares a `celery` exchange (direct) and a `celery`
  queue, bound with routing key `celery`.
- The `rpc://` result backend uses a temporary exclusive reply queue per
  client; warrenmq supports this.
- For `--concurrency>1` use the prefork pool (`-P prefork`, the default);
  on macOS development machines `-P solo` is often easiest for debugging.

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

Declare a queue with a DLX argument. (Note: the broker accepts the argument
but actively routing to the DLX on reject/TTL is not fully implemented yet —
see [Known limitations](operations.md#known-limitations).)

```python
args = {"x-dead-letter-exchange": "dlx", "x-message-ttl": 60000}
ch.queue_declare(queue="jobs", durable=True, arguments=args)
```

---

## Inspecting the broker from Python

Use the management HTTP API:

```python
import requests
print(requests.get("http://localhost:15672/api/queues").json())
print(requests.get("http://localhost:15672/api/overview").json())
```

Or from the shell:

```bash
curl http://localhost:15672/api/queues | jq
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
