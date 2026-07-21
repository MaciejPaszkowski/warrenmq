# warrenmq — load test

The `loadtest/` directory contains a Python load test for the warrenmq
broker. It publishes and consumes a large number of messages over AMQP 0.9.1
(pika) and measures throughput as well as end-to-end latency.

## Quick start (server + test in one command)

```bash
# builds warrenmq, starts the server in the background, runs the test, stops the server
./loadtest/run.sh

# bigger run
./loadtest/run.sh --count 50000 --producers 4 --consumers 4 --size 256
```

Requirements: `go` (to build the server), `python3`,
`pip install -r loadtest/requirements.txt`, `curl`.

## Running against an external broker

If warrenmq is already running (e.g. in Docker):

```bash
./loadtest/run.sh --external
# or with a custom address:
BROKER_URL=amqp://guest:guest@localhost:5672/%2F ./loadtest/run.sh --external
```

## Running the script directly

```bash
# assumes warrenmq is running on localhost:5672
python3 loadtest/bench.py --count 100000 --producers 4 --consumers 4 --size 64

# JSON output for further analysis / CI
python3 loadtest/bench.py --json --count 20000 > result.json
```

## Parameters

| Flag | Default | Description |
|------|---------|-------------|
| `--broker` | `amqp://guest:guest@localhost:5672/%2F` | broker URL |
| `--queue` | `loadtest` | queue name |
| `--count` | 10000 | number of messages to send |
| `--size` | 64 | payload size in bytes |
| `--producers` | 1 | number of concurrent producers |
| `--consumers` | 1 | number of concurrent consumers |
| `--durable` / `--transient` | durable | whether messages are persistent |
| `--latency-samples` | 200 | number of samples for latency measurement |
| `--json` | off | emit result as JSON |

## Metrics measured

- **Publish** — messages/s, send time
- **Consume** — messages/s, receive time (with ACK)
- **Latency** — avg / p50 / p95 / p99 (ms) end-to-end

## Example output

```
=== REPORT ===
Publish: 32,501 msg/s  (10000 msgs / 0.308s)
Consume: 25,262 msg/s  (10000 msgs / 0.396s)
Latency avg=1.24ms  p50=1.10ms  p95=2.05ms  p99=3.18ms
```

See `RESULTS.md` for the recorded benchmark results and hardware details.

## Notes

- The test purges the queue before starting (`queue_purge`).
- The latency phase uses a separate `<queue>.lat` queue (transient).
- `run.sh` cleans up the server process on exit (trap EXIT).
