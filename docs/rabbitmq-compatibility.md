# RabbitMQ compatibility boundary

warrenmq 0.3.0 implements the AMQP 0.9.1 subset needed by the documented
single-producer Flask and single-worker Celery deployment. It is not a
drop-in RabbitMQ replacement for arbitrary applications.

## Supported production contract

- PLAIN authentication and one configured virtual host
- Direct, fanout, topic, and headers exchanges
- Durable, transient, exclusive, and auto-delete queues
- Publisher confirms and mandatory returns
- `Basic.Get`, manual ACK, NACK, reject, recover, prefetch, and redelivery
- Persistent messages on durable queues with synchronous BadgerDB writes
- Dead-letter exchange routing and `x-delivery-limit`
- Ready-queue capacity with `x-max-length` and `x-overflow=reject-publish`
- RabbitMQ-shaped `x-death` history for rejected and delivery-limited messages

## Intentional differences from RabbitMQ

| Area | warrenmq 0.3.0 behavior |
| --- | --- |
| Deployment | Single node; no clustering, quorum queues, mirroring, federation, or replication |
| Transport security | No native TLS; use a private network, VPN, or trusted TLS proxy |
| Authentication | One configured PLAIN credential and virtual host; no users, permissions, or plugins |
| Protocol scope | Unsupported AMQP methods close the channel or connection with an explicit error |
| Celery optional services | Remote control, mingle, gossip, and the `rpc://` result backend require TTL/expiry queues; disable them and keep task status in the application database |
| Exchange bindings | Exchange-to-exchange bindings return `NOT_IMPLEMENTED` |
| TTL and expiry | Queue TTL, queue expiry, and per-message expiration are rejected |
| Priority | Priority queues and non-zero message priority are rejected |
| Queue overflow | `x-max-length` must be paired with `x-overflow=reject-publish`; RabbitMQ `drop-head` and dead-lettering caused by maximum length are not implemented. A multi-route publication is rejected before writing any destination if one destination is full |
| Exchange lifecycle | Auto-delete exchanges and exchange arguments are rejected; auto-delete queues are supported |
| Dead lettering | Supports reject and delivery-limit reasons; it does not implement RabbitMQ TTL or max-length reasons |
| Delivery limits | `x-delivery-limit` is supported for classic durable task queues; RabbitMQ commonly associates delivery limits with quorum queues |
| Management | Small authenticated JSON/Prometheus API, not RabbitMQ Management API compatibility |
| Policies and plugins | No policies, shovel, streams, delayed-message plugin, or runtime extension system |
| Flow control | No RabbitMQ memory/disk alarms or publisher blocking protocol |

Applications must test their exact client and topology against warrenmq. A
successful connection from a RabbitMQ client library does not imply support
for every RabbitMQ extension exposed by that library.
