# warrenmq — Documentation

| Document | Audience | Description |
|----------|----------|-------------|
| [README.md](../README.md) | everyone | project overview, quick start, feature list |
| [docs/operations.md](operations.md) | operators / SRE | installing, configuring, running, monitoring, backup, troubleshooting |
| [docs/clients.md](clients.md) | developers | publishing & consuming from Python, Celery, aio-pika |
| [loadtest/README.md](../loadtest/README.md) | QA / perf | running the load test harness |
| [loadtest/RESULTS.md](../loadtest/RESULTS.md) | QA / perf | recorded benchmark results + test environment |
| [AGENTS.md](../AGENTS.md) | AI agents | build/test commands, architecture, known limitations |

## Where to start

- **I want to run warrenmq** → [`operations.md`](operations.md#running)
- **I want to configure it** → [`operations.md#configuration`](operations.md#configuration)
- **I want to send/consume messages** → [`clients.md`](clients.md)
- **I want to use Celery** → [`clients.md#celery`](clients.md#celery)
- **I want to benchmark it** → [`loadtest/README.md`](../loadtest/README.md)
- **Something is broken** → [`operations.md#troubleshooting`](operations.md#troubleshooting)
