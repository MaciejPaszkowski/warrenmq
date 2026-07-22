# warrenmq — Operations Guide

This document is the operator-facing guide for running, configuring and
maintaining a **warrenmq** broker in a production-like environment. It covers
installation, configuration, day-to-day operations, monitoring, backup and
troubleshooting.

For the user-facing client guide (publish/consume from Python/Celery) see
[`docs/clients.md`](clients.md).

---

## Table of contents

1. [Overview](#overview)
2. [Installation](#installation)
3. [Configuration](#configuration)
4. [Running](#running)
5. [Authentication & security](#authentication--security)
6. [AMQP protocol support](#amqp-protocol-support)
7. [Management API](#management-api)
8. [CLI](#cli)
9. [Monitoring](#monitoring)
10. [Backup & restore](#backup--restore)
11. [Upgrades](#upgrades)
12. [Tuning](#tuning)
13. [Troubleshooting](#troubleshooting)
14. [Known limitations](#known-limitations)

---

## Overview

warrenmq is a single-node AMQP 0.9.1 broker written in Go. It is designed as a
lightweight, self-contained alternative to RabbitMQ for asynchronous task-queue
workloads (Celery, kombu, pika). State is persisted with an embedded BadgerDB
database.

| Component | Default port |
|-----------|-------------|
| AMQP listener | 5672 |
| Management HTTP API + Prometheus metrics | 15672 |

The broker ships as a single static binary (`warrenmq`) and a CLI (`warrenmq-cli`).

---

## Installation

### Option A — build from source

```bash
git clone <repo-url> warrenmq && cd warrenmq
go build -o warrenmq     ./cmd/mqserver
go build -o warrenmq-cli ./cmd/mqcli
sudo install warrenmq warrenmq-cli /usr/local/bin/
```

Requires Go 1.25+.

### Option B — Docker

```bash
docker compose -f docker/docker-compose.yml up --build -d
```

This builds the image (Go builder + distroless runtime) and exposes
`5672` and `15672` on the host. Data is kept in the `warrenmq-data` volume.

### Option C — binary release

Drop the prebuilt `warrenmq` binary on `PATH` and the `warrenmq-cli` binary
next to it. No runtime dependencies (static binary, no CGO).

---

## Configuration

warrenmq reads a YAML config file (default flag: `-config configs/mqserver.yaml`).
Every field has a sensible default, so the file can be partial.

### Reference config

```yaml
server:
  amqp_addr: 127.0.0.1:5672
  heartbeat: 60s
  max_frame_size: 131072
  vhost: /
  username: guest
  password: guest
  # username_file and password_file override inline values when configured

storage:
  path: /var/lib/warrenmq/data
  sync_writes: true

logging:
  level: info            # debug | info | warn | error
  format: json           # json | text

management:
  addr: 127.0.0.1:15672
  username: guest
  password: guest
```

### Field reference

| Key | Default | Description |
|-----|---------|-------------|
| `server.amqp_addr` | `127.0.0.1:5672` | TCP address the AMQP listener binds to |
| `server.heartbeat` | `60s` | AMQP heartbeat interval negotiated with clients |
| `server.max_frame_size` | `131072` | Maximum AMQP frame size advertised in `Connection.Tune` |
| `server.vhost` | `/` | The only virtual host accepted by the broker |
| `server.username` / `server.password` | `guest` / `guest` | PLAIN credentials (see Security) |
| `server.username_file` / `server.password_file` | empty | Docker/Kubernetes secret files; override inline values |
| `storage.path` | `/var/lib/warrenmq/data` | BadgerDB data directory |
| `storage.sync_writes` | `true` | Synchronize BadgerDB commits for strict durability |
| `logging.level` | `info` | Log verbosity |
| `logging.format` | `json` | Log output format |
| `management.addr` | `127.0.0.1:15672` | Management HTTP API address |
| `management.username` / `management.password` | `guest` / `guest` | HTTP Basic credentials |
| `management.username_file` / `management.password_file` | empty | Management secret files; override inline values |

### Environment variables

The systemd unit honors `WARRENMQ_LOG_LEVEL`. All other settings come from
the YAML file. Environment variables do not override YAML keys.

### Reconfiguring with `scripts/configure.sh`

The helper script `scripts/configure.sh` reads and writes the YAML config.
Two modes:

**Interactive** — prompts for each value, showing the current one as default:

```bash
./scripts/configure.sh
```

**Flag-driven** — set individual fields non-interactively:

```bash
./scripts/configure.sh --amqp-port 5673 --mgmt-port 15673 --log-level debug
./scripts/configure.sh --storage-path /data/warrenmq --heartbeat 30s --log-format text
```

Other actions:

```bash
./scripts/configure.sh --show                # print current config
./scripts/configure.sh --reset               # restore factory defaults
./scripts/configure.sh --config /etc/warrenmq/mqserver.yaml --amqp-port 5672
./scripts/configure.sh --help                # full flag reference
```

Settable fields:

| Flag | Field |
|------|-------|
| `--amqp-addr <host:port>` | `server.amqp_addr` |
| `--amqp-port <port>` | port part of `server.amqp_addr` |
| `--mgmt-addr <host:port>` | `management.addr` |
| `--mgmt-port <port>` | port part of `management.addr` |
| `--storage-path <path>` | `storage.path` |
| `--sync-writes <bool>` | `storage.sync_writes` |
| `--heartbeat <dur>` | `server.heartbeat` |
| `--max-frame-size <n>` | `server.max_frame_size` |
| `--vhost <path>` | `server.vhost` |
| `--username <user>` | `server.username` |
| `--password <pass>` | `server.password` |
| `--log-level <lvl>` | `logging.level` (`debug\|info\|warn\|error`) |
| `--log-format <fmt>` | `logging.format` (`json\|text`) |

The script validates ports, durations and log levels, and writes a
`.bak` backup next to the config file before overwriting it. After
changing the config, restart the broker for the new values to take
effect.


---

## Running

### Locally (foreground)

```bash
./warrenmq -config configs/mqserver.yaml
```

For a quick local test with a writable data directory:

```bash
mkdir -p /tmp/warrenmq-data
sed 's|/var/lib/warrenmq/data|/tmp/warrenmq-data|' configs/mqserver.yaml > /tmp/warrenmq.yaml
./warrenmq -config /tmp/warrenmq.yaml
```

### Docker

```bash
docker compose -f docker/docker-compose.yml up -d
```

Logs: `docker compose -f docker/docker-compose.yml logs -f`.

### systemd (bare metal / VM)

```bash
sudo install docker/warrenmq.service /etc/systemd/system/warrenmq.service
sudo install configs/mqserver.yaml /etc/warrenmq/mqserver.yaml
sudo useradd -r -s /usr/sbin/nologin warrenmq
sudo install -d -o warrenmq -g warrenmq /var/lib/warrenmq
sudo systemctl daemon-reload
sudo systemctl enable --now warrenmq
```

Useful commands:

```bash
systemctl status  warrenmq
journalctl -u warrenmq -f
systemctl restart warrenmq
```

### Graceful shutdown

Send `SIGINT` or `SIGTERM`. The broker closes the listener, drains in-flight
channels and flushes BadgerDB. systemd's `Restart=on-failure` will restart it
if it exits non-zero.

---

## Authentication & security

The broker validates the configured PLAIN username, password, and virtual host.
The management API separately requires HTTP Basic authentication.

Recommendations until native TLS lands:

- Run the broker on a private network or behind a firewall.
- Bind `amqp_addr` and `management.addr` to `127.0.0.1` if only local clients
  need access:
  ```yaml
  server:
    amqp_addr: 127.0.0.1:5672
  management:
    addr: 127.0.0.1:15672
  ```
- Put the management API behind an authenticated reverse proxy (nginx,
  Caddy) in any shared environment.
- Use `username_file` and `password_file` with Docker or Kubernetes secrets.
  Secret files take precedence over inline values and only one final newline
  is removed.
- Do not publish port 5672 from the production container network. Cross-host
  traffic requires a VPN or trusted TLS proxy.

---

## AMQP protocol support

warrenmq implements the subset of AMQP 0.9.1 required by Celery/kombu/pika:

- **Connection**: Start, StartOk, Tune, TuneOk, Open, OpenOk, Close, CloseOk
- **Channel**: Open, OpenOk, Close, CloseOk
- **Exchange**: Declare, DeclareOk, Delete, DeleteOk (`Bind` and `Unbind` return `NOT_IMPLEMENTED`)
- **Queue**: Declare, DeclareOk, Bind, BindOk, Unbind, UnbindOk, Purge, PurgeOk, Delete, DeleteOk
- **Basic**: Qos, QosOk, Consume, ConsumeOk, Cancel, CancelOk, Publish, Deliver, Get, GetOk, GetEmpty, Ack, Nack, Reject, Recover, Return
- **Confirm**: Select, SelectOk

Exchange types: `direct`, `fanout`, `topic`, `headers`.

Every declared queue is automatically bound to the default exchange `""`
with `routing_key = queue_name` (RabbitMQ-compatible behaviour).

---

## Management API

JSON over HTTP on `management.addr` (default `:15672`).

| Method | Path | Description |
|--------|------|-------------|
| `GET` | `/healthz` | health check, returns `{"status":"ok"}` |
| `GET` | `/readyz` | schema, storage readability, and data-path readiness |
| `GET` | `/api/overview` | broker overview (product, version, queue_count, ready_messages) |
| `GET` | `/api/exchanges` | list all exchanges |
| `GET` | `/api/queues` | list all queues with stats |
| `GET` | `/api/queues/{name}` | (future) queue detail — currently falls through to list |
| `DELETE` | `/api/queues/{name}` | delete a queue (with its bindings) |
| `POST` | `/api/queues/{name}/purge` | purge all ready messages from a queue |
| `GET` | `/api/bindings` | list all durable bindings |
| `GET` | `/metrics` | Prometheus metrics (text/plain) |

### Examples

```bash
curl http://localhost:15672/healthz
curl -u guest:guest http://localhost:15672/api/overview | jq
curl -u guest:guest http://localhost:15672/api/queues | jq
curl -u guest:guest -X POST  http://localhost:15672/api/queues/celery/purge
curl -u guest:guest -X DELETE http://localhost:15672/api/queues/stale-queue
```

---

## CLI

`warrenmq-cli` talks to the management API. Use `-addr` to point at a
different broker.

```
warrenmq-cli status                 # broker overview
warrenmq-cli queue list             # list queues
warrenmq-cli queue purge <name>      # purge messages from a queue
warrenmq-cli queue delete <name>     # delete a queue
warrenmq-cli exchange               # list exchanges
warrenmq-cli bindings               # list bindings
warrenmq-cli purge <queue>          # shortcut for "queue purge"
warrenmq-cli delete-queue <queue>  # shortcut for "queue delete"
```

Flags:
- `-addr <url>` — management API base URL (default `http://localhost:15672`)

---

## Monitoring

### Prometheus

Scrape the authenticated `/metrics` endpoint on the management port. Metrics
include per-queue ready, in-flight, consumer, oldest-message-age gauges and
publish, confirm, deliver, ACK, reject, requeue, redelivery, dead-letter, and
dead-letter-failure counters. Global series cover authentication/storage
failures, process start time, storage size, and filesystem free space.

| Metric | Description |
|--------|-------------|
| `warrenmq_queues_total` | total number of queues |
| `warrenmq_ready_messages_total` | ready messages across all queues |
| `warrenmq_consumers_total` | active consumers across all queues |
| `warrenmq_queue_oldest_message_age_seconds` | age of the oldest ready message by queue |
| `warrenmq_queue_dead_lettered_total` | dead-letter operations by source queue |
| `warrenmq_auth_failures_total` | rejected AMQP and management authentications |
| `warrenmq_storage_failures_total` | failed storage operations |
| `warrenmq_storage_free_ratio` | available filesystem fraction |

Example `prometheus.yml` snippet:

```yaml
scrape_configs:
  - job_name: warrenmq
    static_configs:
      - targets: ['warrenmq-host:15672']
    metrics_path: /metrics
    basic_auth:
      username: prometheus
      password_file: /run/secrets/warrenmq_metrics_password
```

Alert rules are provided in [`monitoring/alerts.yaml`](../monitoring/alerts.yaml).
The readiness alert expects a Prometheus blackbox job named
`warrenmq-readiness` probing `/readyz`.

### Health check

`GET /healthz` is liveness only. `GET /readyz` returns 200 only after schema
version 4 is validated, durable state is recovered, a storage write/read/delete
probe succeeds, and the AMQP listener is accepting connections. Shutdown and a
failed storage probe immediately remove readiness. Use the endpoints as
separate liveness and readiness probes.

### Logs

Structured logs (JSON by default) go to stdout. Fields include `time`,
`level`, `msg`. Increase verbosity with `logging.level: debug` to trace
AMQP frames and method dispatch.

---

## Backup & restore

A complete deployment has two state components: the broker BadgerDB directory
and the Flask/Celery `tasks.db` SQLite database. Back up and restore them as one
system bundle.

### Cold backup

Stop ingress, outbox, and the worker before stopping the broker. The guarded
backup acquires the BadgerDB lock and an exclusive SQLite transaction, creates
the SQLite component through the backup API, and records both schema versions,
table counts, a UTC timestamp, and per-file SHA-256 checksums:

```bash
systemctl stop flask-app celery-outbox celery-worker
systemctl stop warrenmq
scripts/backup.sh /var/lib/warrenmq/data /var/lib/flask-celery/state/tasks.db \
  /srv/backups/warrenmq-system-$(date +%F).tar.gz
scripts/verify_backup.sh /srv/backups/warrenmq-system-$(date +%F).tar.gz
systemctl start warrenmq
systemctl start celery-worker celery-outbox flask-app
```

For the production Compose example, the same stop/start ordering and automatic
verification are implemented by:

```bash
scripts/compose_bundle_backup.sh /srv/backups/warrenmq-system-$(date +%F).tar.gz
```

The scripts wrap `mqtool bundle-backup`, `mqtool bundle-verify`, and
`mqtool bundle-restore`. The original broker-only `backup`, `verify`, and
`restore` commands remain available for compatibility. Never copy either live
data component. Store backups encrypted off-host and apply a documented
retention policy.

### Restore

```bash
systemctl stop warrenmq
install -d -o warrenmq -g warrenmq /var/lib/warrenmq/restore-target
install -d -o flask -g flask /var/lib/flask-celery/restore-target
scripts/restore.sh /srv/backups/warrenmq-system-2026-07-21.tar.gz \
  /var/lib/warrenmq/restore-target /var/lib/flask-celery/restore-target
# Point storage.path and DATABASE_PATH at the restored components, then start.
```

Restore verifies both components in staging before changing either target. It
refuses incompatible schemas, invalid checksums, unsafe archive paths, symlink
targets, relative paths, and non-empty targets. On startup the broker replays
durable topology and requeues in-flight messages.

### Disaster-recovery notes

- warrenmq is single-node — there is no replication. Treat the data
  directory as the single source of truth.
- BadgerDB runs value-log garbage collection automatically every 5 minutes;
  no manual compaction is required.

---

## Upgrades

warrenmq keeps a schema version key in BadgerDB (`v:version`). Newer broker
versions check this on startup.

Upgrade procedure:

```bash
# 1. create and verify a cold backup
systemctl stop warrenmq
mqtool backup -data /var/lib/warrenmq/data -output /srv/backups/warrenmq-pre-upgrade.tar.gz
mqtool verify -archive /srv/backups/warrenmq-pre-upgrade.tar.gz

# 2. replace binary
sudo install warrenmq /usr/local/bin/warrenmq
sudo install warrenmq-cli /usr/local/bin/warrenmq-cli

# 3. start; check the version in the overview
systemctl start warrenmq
curl -su guest:guest localhost:15672/api/overview | jq .version
```

If the new version requires a storage migration it will log a clear message
and refuse to start. Roll back the binary and restore the backup.

---

## Tuning

### Throughput

- Increase `server.max_frame_size` for large payloads (reduces frame
  fragmentation). Typical values: `131072` (128 KiB) to `1048576` (1 MiB).
- Keep `storage.sync_writes: true` for strict durability. Setting it to `false`
  improves throughput but permits loss of recently accepted writes after host
  power loss.
- Client-side: use `basic_qos(prefetch_count=256+)` for consumers and
  reuse a single AMQP connection across channels.

### Connection limits

The systemd unit sets `LimitNOFILE=65536`. For >10k concurrent
connections, raise this and the kernel limits:

```bash
# /etc/sysctl.conf
net.core.somaxconn=65535
```

### BadgerDB

The default options (no compression, 64 MiB value log files) favour
throughput. To reduce disk usage at the cost of CPU, enable compression
by editing `internal/storage/storage.go` (`options.Snappy` instead of
`options.None`) and rebuilding.

---

## Troubleshooting

### Broker does not start

- Check the log: `journalctl -u warrenmq -n 50 --no-pager`.
- Common causes: the data directory is not writable, the AMQP or
  management port is already taken, or the config file path is wrong.

```bash
curl http://localhost:15672/healthz   # should return {"status":"ok"}
```

### Clients cannot connect / connection drops immediately

- Verify the broker is listening: `ss -ltnp | grep 5672`.
- Run the client with debug logging. For pika:
  ```python
  import logging; logging.basicConfig(level=logging.DEBUG)
  ```
- The broker logs every method it receives at `logging.level: debug`; compare
  the frames with what the client sends.

### Messages are not delivered

- Check queue stats: `warrenmq-cli queue list` — does the queue have
  `Consumers > 0`?
- Is the queue bound to the exchange you publish to?
  (`warrenmq-cli bindings`).
- The default exchange `""` auto-binds every queue with
  `routing_key = queue_name`; publishing to `""` with `routing_key=foo`
  lands in queue `foo`.

### Celery tasks are not picked up / "unregistered task"

- Make sure the worker module is importable: run the worker with
  `PYTHONPATH=<dir>` so the task module resolves.
- Confirm the worker registered the task on startup (look for
  `[tasks] . mymodule.add` in the worker log).

### Disk full / data directory grows

- BadgerDB value-log GC runs automatically. If the directory keeps growing,
  stop the broker and run a one-off compaction by restarting it (BadgerDB
  compacts on open if needed).
- Purge old queues you no longer need: `warrenmq-cli queue delete <name>`.

### Slow consumers / messages pile up

- Increase `prefetch_count` on consumers.
- Add more consumer processes.
- Verify the broker is not CPU-bound (`top`/`htop`); warrenmq should use one
  CPU for the dispatch loop.

### Reset to a clean state

```bash
systemctl stop warrenmq
rm -rf /var/lib/warrenmq/data
systemctl start warrenmq
```

All durable exchanges, queues, bindings and messages are lost.

---

## Known limitations

- **Single node only** — no clustering, replication or HA.
- **TLS not implemented** — AMQP listener is plaintext. Use a reverse proxy
  or a VPN until TLS lands.
- **PLAIN auth only** — credentials are validated, but sent over plaintext
  unless the connection is protected by a trusted tunnel or proxy.
- **TTL and expiry are not implemented** — queue `x-message-ttl` and
  `x-expires`, and per-message `expiration`, are rejected instead of silently
  behaving as FIFO messages.
- **Priority queues are not implemented** — `x-max-priority` and non-zero
  message priority are rejected instead of silently ignoring priority.
- **Exchange-to-exchange bindings are not implemented** — `Exchange.Bind`
  and `Exchange.Unbind` return `NOT_IMPLEMENTED`.

For the full, current list see `AGENTS.md` → “Known limitations”.
