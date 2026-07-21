# warrenmq

A Celery-compatible AMQP 0.9.1 message broker written in Go. Single-node,
persistent, designed for asynchronous task queue workloads (e.g. Celery).

**Documentation**

- [Operations guide](docs/operations.md) — install, configure, run, monitor, back up, troubleshoot
- [Client guide](docs/clients.md) — publish & consume from pika / aio-pika / Celery
- [Load test](loadtest/README.md) — benchmark harness · [results](loadtest/RESULTS.md)
- [Changelog](CHANGELOG.md) — release history and upgrade-relevant changes

## Features

- AMQP 0.9.1 protocol (TCP port 5672)
- Compatible with `pika`, `aio-pika`, `celery` (AMQP transport) and `kombu`
- Exchanges: `direct`, `fanout`, `topic`, `headers`
- Queues: durable, exclusive, auto-delete; auto-bound to the default exchange
- Persistent messages via BadgerDB (survive broker restart)
- `Basic.Publish`, `Consume`, `Ack`, `Nack`, `Reject`, `Qos`, `Recover`
- Publisher confirms (`Confirm.Select`)
- JSON management API (port 15672) + Prometheus metrics (`/metrics`)
- `mqcli` management CLI
- Docker + docker-compose deployment; systemd unit

## Quick start

### Build

Requires Go 1.25+ (module declares `go 1.25`).

```bash
go build -o mqserver ./cmd/mqserver
go build -o mqcli   ./cmd/mqcli
```

### Run

```bash
./mqserver -config configs/mqserver.yaml
```

### Docker

```bash
docker compose -f docker/docker-compose.yml up --build
```

## Using with Python / Celery

```python
# Celery
app = Celery("tasks", broker="amqp://guest:guest@localhost:5672/%2F")

@app.task
def add(x, y):
    return x + y

add.delay(2, 3).get(timeout=10)  # -> 5
```

```python
# pika
import pika
conn = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5672))
ch = conn.channel()
ch.queue_declare(queue="tasks", durable=True)
ch.basic_publish(exchange="", routing_key="tasks",
                 body=b"hello",
                 properties=pika.BasicProperties(delivery_mode=2))
```

## Management API

| Endpoint | Description |
|----------|-------------|
| `GET /healthz` | health check |
| `GET /api/overview` | broker overview |
| `GET /api/exchanges` | list exchanges |
| `GET /api/queues` | list queues |
| `DELETE /api/queues/{name}` | delete a queue |
| `POST /api/queues/{name}/purge` | purge a queue |
| `GET /api/bindings` | list bindings |
| `GET /metrics` | Prometheus metrics |

## CLI

```
mqcli status                 broker overview
mqcli queue list            list queues
mqcli queue purge <name>    purge messages
mqcli queue delete <name>   delete a queue
mqcli exchange              list exchanges
mqcli bindings              list bindings
```

## Configuration

See `configs/mqserver.yaml`. Key fields:

```yaml
server:
  amqp_addr: 127.0.0.1:5672
  heartbeat: 60s
  max_frame_size: 131072
storage:
  path: /var/lib/warrenmq/data
  sync_writes: true
logging:
  level: info
  format: json
management:
  addr: 127.0.0.1:15672
  username: guest
  password: guest
```

## Performance

Version 0.2.0 with strict synchronous durability, one producer, one consumer,
10,000 durable 64-byte messages:

- publish: ~4.4k msg/s
- consume: ~2.9k msg/s
- end-to-end latency: 88 ms average, 144 ms p99

See the [load-test results](loadtest/RESULTS.md) for historical and current
measurement context. Results with `sync_writes: false` are not directly
comparable with the strict-durability defaults in 0.2.0.

## Project layout

```
cmd/mqserver/        broker binary
cmd/mqcli/           management CLI
internal/amqp/       AMQP 0.9.1 frame + method codec
internal/broker/     exchange, queue, routing, consumers
internal/channel/    channel state, delivery tags
internal/connection/ TCP connection, handshake, dispatch
internal/server/     TCP listener + dispatch loop
internal/storage/    BadgerDB persistence
internal/api/        HTTP management API
internal/config/     config loader
internal/logging/    structured logger
scripts/             Python smoke tests + benchmark
docker/              Dockerfile, compose, systemd
```

## Status

This is a Celery-compatible broker, **not** a 100% RabbitMQ clone.
Single node only (no clustering/HA). PLAIN authentication is enforced, but TLS
is not yet implemented.

## License

Apache-2.0
