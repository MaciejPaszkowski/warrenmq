# warrenmq Load Test — Results

This document records the results of the `loadtest/` benchmark suite run
against the **warrenmq** broker (single node, in-memory + BadgerDB persistent
storage). All numbers below were measured with the included
`loadtest/bench.py` harness, which publishes and consumes messages over
AMQP 0.9.1 using the `pika` Python client.

## Version 0.2.0 strict-durability check

The 0.2.0 release was checked on 2026-07-21 with Go 1.25,
`storage.sync_writes=true`, one producer, one consumer, and 10,000 durable
64-byte messages:

| Publish | Consume | Latency avg | Latency p99 |
|--------:|--------:|------------:|------------:|
| 4,424 msg/s | 2,942 msg/s | 88.06 ms | 143.86 ms |

These results exercise a stricter durability boundary and are not directly
comparable with the historical 0.1.0 results below, which used asynchronous
BadgerDB writes.

## Historical 0.1.0 test environment

| Item | Value |
|------|-------|
| Machine | MacBook Pro (Mac16,8) |
| CPU | Apple M4 Pro, 14 cores (10 Performance + 4 Efficiency) |
| Memory | 24 GB unified |
| OS | macOS 26.5.2 (Build 25F84), darwin/arm64 |
| Go toolchain | go1.26.3 darwin/arm64 |
| Broker | warrenmq 0.1.0 (single node) |
| Storage backend | BadgerDB v4.9.4, data dir on local SSD |
| Client | Python 3.9 + pika 1.4.1 (BlockingConnection) |
| Test date | 2026-07-18 |

The broker was built with default settings (`go build -o warrenmq ./cmd/mqserver`)
and started by `loadtest/run.sh` with a temporary data directory under `/tmp`.
Each scenario purges the queue before publishing, so publish and consume phases
are sequential and independent.

## What is measured

- **Publish** — throughput in messages/second when sending N messages from
  P concurrent producers (each producer has its own AMQP connection).
- **Consume** — throughput in messages/second when draining the queue with C
  concurrent consumers using `basic_qos(prefetch_count=256)` and `basic_ack`
  per message.
- **Latency** — end-to-end one-way latency (publish timestamp placed in the
  `ts` header, measured on consume). Reported as average, p50, p95, p99
  in milliseconds, over `--latency-samples` (default 200) round-trips.

## Scenarios

All scenarios use the default broker URL `amqp://guest:guest@localhost:5672/%2F`
and a single queue named `loadtest` (durable unless `--transient` is set).

| # | Scenario | Count | Producers | Consumers | Payload | Persistence |
|---|----------|-------|-----------|-----------|---------|-------------|
| S1 | Single producer / consumer, small msg | 10,000 | 1 | 1 | 64 B | durable |
| S2 | Parallel 4×4, medium msg | 50,000 | 4 | 4 | 256 B | durable |
| S3 | Parallel 2×2, transient | 50,000 | 2 | 2 | 64 B | transient |
| S4 | Large batch 4×4 | 100,000 | 4 | 4 | 64 B | durable |
| S5 | Parallel 4×4, large msg | 20,000 | 4 | 4 | 1,024 B | durable |
| S6 | High parallelism 8×8, transient | 20,000 | 8 | 8 | 64 B | transient |

## Results

| Scenario | Publish (msg/s) | Consume (msg/s) | Latency avg (ms) | Latency p99 (ms) |
|----------|---------------:|----------------:|-----------------:|-----------------:|
| S1 — 10k durable, 1×1, 64 B   | 31,450 | 25,074 | 0.96 | 2.44 |
| S2 — 50k durable, 4×4, 256 B  | 17,423 | 22,582 | 0.88 | 1.50 |
| S3 — 50k transient, 2×2, 64 B | 20,490 | 27,363 | 0.84 | 2.01 |
| S4 — 100k durable, 4×4, 64 B  | 17,312 | 23,594 | 0.89 | 1.69 |
| S5 — 20k durable, 4×4, 1 KB   | 17,212 | 19,761 | 0.87 | 1.53 |
| S6 — 20k transient, 8×8, 64 B | 17,182 | 23,488 | 0.81 | 1.44 |

## Observations

- **Throughput** sits in the **17k–31k msg/s** range for publish and
  **20k–27k msg/s** for consume across all configurations, comfortably
  exceeding the project's 10k msg/s design target.
- **Single-connection** scenarios (S1) achieve the highest publish rate
  (~31k msg/s) because there is no connection-level contention and
  BadgerDB writes are batched in a single goroutine.
- **Transient** messages (S3, S6) are faster than durable ones, as expected,
  since they skip BadgerDB and are held in an in-memory map on the queue.
- **Latency** stays under **1 ms average** and under **2.5 ms p99** in every
  scenario, including the 100k-message run. The p99 worst case (2.44 ms)
  occurs for the single-connection small-message case, likely due to
  client-side blocking-call overhead rather than the broker.
- **Scaling producers/consumers** from 4×4 to 8×8 (S2 vs S6) does not
  meaningfully increase throughput, suggesting the bottleneck at this size
  is the single Python client process and AMQP frame encoding rather than
  the broker. Broker-side CPU usage remained modest.
- **Payload size** (S5, 1 KB) reduces consume throughput slightly (19.7k
  vs 22–27k for smaller payloads) due to the extra framing and memory copy,
  but publish is unaffected.

## Reproducing

```bash
# install client
pip install -r loadtest/requirements.txt

# run the full suite (each line starts/stops the broker automatically)
./loadtest/run.sh --json --count 10000  --producers 1 --consumers 1 --size 64    > s1.json
./loadtest/run.sh --json --count 50000  --producers 4 --consumers 4 --size 256   > s2.json
./loadtest/run.sh --json --count 50000  --producers 2 --consumers 2 --transient > s3.json
./loadtest/run.sh --json --count 100000 --producers 4 --consumers 4 --size 64    > s4.json
./loadtest/run.sh --json --count 20000  --producers 4 --consumers 4 --size 1024  > s5.json
./loadtest/run.sh --json --count 20000  --producers 8 --consumers 8 --transient > s6.json
```

Each `*.json` file contains the full structured result
(`publish`, `consume`, `latency_ms` blocks) for programmatic comparison.

## Caveats

- Results were obtained on a developer laptop, not a dedicated server.
  Absolute numbers will vary on different hardware; the relative shape
  (durable vs transient, payload sensitivity, latency distribution) should
  remain comparable.
- The benchmark uses Python's `pika` `BlockingConnection`, which is not the
  fastest AMQP client. A Go or `aio-pika` based client would likely push the
  broker harder and expose higher ceilings.
- The broker was configured with the default BadgerDB options
  (`SyncWrites=false`, no compression). Enabling synchronous writes
  compression would trade throughput for durability/space differently.
- Single node only — there is no clustering, so these numbers do not
  account for replication overhead.
