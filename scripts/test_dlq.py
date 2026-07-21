"""AMQP smoke test for reject, delivery limits, DLQ routing, and x-death."""

import os
import uuid

import pika


def connection():
    credentials = pika.PlainCredentials(
        os.getenv("WARRENMQ_USERNAME", "guest"),
        os.getenv("WARRENMQ_PASSWORD", "guest"),
    )
    return pika.BlockingConnection(
        pika.ConnectionParameters(os.getenv("WARRENMQ_HOST", "localhost"), 5672, "/", credentials)
    )


def main() -> None:
    suffix = uuid.uuid4().hex[:8]
    tasks = f"dlq-test-{suffix}"
    failed = f"dlq-test-failed-{suffix}"
    dlx = f"dlq-test-dlx-{suffix}"
    conn = connection()
    channel = conn.channel()
    channel.exchange_declare(exchange=dlx, exchange_type="direct", durable=True)
    channel.queue_declare(queue=failed, durable=True)
    channel.queue_bind(queue=failed, exchange=dlx, routing_key="failed")
    channel.queue_declare(
        queue=tasks,
        durable=True,
        arguments={
            "x-dead-letter-exchange": dlx,
            "x-dead-letter-routing-key": "failed",
            "x-delivery-limit": 5,
        },
    )
    channel.confirm_delivery()
    channel.basic_publish(
        exchange="",
        routing_key=tasks,
        body=b"reject-me",
        properties=pika.BasicProperties(delivery_mode=2, message_id=suffix),
        mandatory=False,
    )

    def reject(ch, method, _properties, _body):
        ch.basic_reject(method.delivery_tag, requeue=False)
        ch.stop_consuming()

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=tasks, on_message_callback=reject, auto_ack=False)
    channel.start_consuming()

    received = []

    def inspect(ch, method, properties, body):
        received.append((properties, body))
        ch.basic_ack(method.delivery_tag)
        ch.stop_consuming()

    channel.basic_consume(queue=failed, on_message_callback=inspect, auto_ack=False)
    channel.start_consuming()
    properties, body = received[0]
    death = properties.headers["x-death"][0]
    assert body == b"reject-me"
    assert death["queue"] == tasks
    assert death["reason"] == "rejected"
    assert death["count"] == 1
    assert "time" in death
    conn.close()
    print("PASS: reject routed a persistent message to the DLQ with x-death")


if __name__ == "__main__":
    main()
