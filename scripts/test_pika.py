"""Smoke test for warrenmq using pika (AMQP 0.9.1 client).

Requires: pip install pika
Run: python3 scripts/test_pika.py
"""
import pika
import sys
import time


def main() -> int:
    params = pika.ConnectionParameters("localhost", 5672, "/", pika.PlainCredentials("guest", "guest"))
    conn = pika.BlockingConnection(params)
    ch = conn.channel()

    ch.queue_declare(queue="tasks", durable=True)
    ch.queue_bind(queue="tasks", exchange="", routing_key="tasks")
    ch.queue_purge(queue="tasks")

    ch.confirm_delivery()

    # publish 5 persistent messages
    for i in range(5):
        ch.basic_publish(
            exchange="",
            routing_key="tasks",
            body=f"job-{i}".encode(),
            properties=pika.BasicProperties(delivery_mode=2, content_type="text/plain"),
        )
    print("published 5 messages")

    received = []

    def on_msg(ch_, method, properties, body):
        received.append(body)
        ch_.basic_ack(method.delivery_tag)
        if len(received) >= 5:
            ch_.stop_consuming()

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue="tasks", on_message_callback=on_msg)
    ch.start_consuming()

    if len(received) != 5:
        print(f"FAIL: expected 5, got {len(received)}", file=sys.stderr)
        return 1
    for i, b in enumerate(received):
        assert b == f"job-{i}".encode(), f"unexpected body: {b}"
    print("PASS: received and acked 5 messages")
    conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
