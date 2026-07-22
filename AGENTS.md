# warrenmq — agent notes

## Communication language

- All conversation with the user MUST be in **Polish** (responses,
  explanations, status updates, questions, summaries).
- All code, identifiers, comments, commit messages, documentation
  (README, RESULTS, AGENTS.md, inline help, CLI strings, log messages,
  config keys) MUST be in **English**.

In short: **talk Polish, write code/docs English.**

## Build & run

```bash
go build ./...                     # build everything
go build -o mqserver ./cmd/mqserver
go build -o mqcli ./cmd/mqcli
./mqserver -config configs/mqserver.yaml   # for local testing use a config with
                                          # storage.path under a writable dir
                                          # (the shipped config uses /var/lib/warrenmq)
```

For local testing, create a config with `storage.path: /tmp/warrenmq-data` because
the default config points at `/var/lib/warrenmq` which is not writable without root.

## Tests

```bash
go test ./internal/broker/         # unit + e2e (uses temp BadgerDB)
```

Integration smoke tests (require the broker to be running):

```bash
python3 scripts/test_pika.py        # pika publish+consume
python3 scripts/test_celery.py      # celery task (needs a worker running)
python3 -m celery -A scripts.test_celery worker --loglevel=info -P solo --without-mingle --without-gossip
python3 scripts/benchmark.py        # throughput benchmark
```

Run `test_celery.py` with `PYTHONPATH=scripts` so the `test_celery` module
imports correctly.

## Lint / vet

```bash
go vet ./...
```

There is one cosmetic `go vet` warning about `Writer.WriteByte` not returning
an error (it intentionally uses `append` for ergonomics). It does not affect
correctness.

## Architecture

See `README.md` for the component layout. The dispatch path is:

```
TCP server -> connection.Handle -> dispatchMethod -> broker
broker.Publish -> route -> enqueue (BadgerDB / in-memory transient)
server.dispatchLoop -> broker.Dispatch -> Channel.Deliver -> client
```

## Known limitations

- Single node only (no clustering / replication)
- Native TLS is not implemented; PLAIN credentials are validated but require
  a private network, VPN, or trusted TLS proxy for transport security.
- Queue TTL, queue expiry, and per-message expiration are not implemented and
  are rejected explicitly.
- Priority queues and non-zero message priority are not implemented and are
  rejected explicitly.
- Exchange-to-exchange bindings are not implemented and return
  `NOT_IMPLEMENTED`.
