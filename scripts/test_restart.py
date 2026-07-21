"""Persistent-message restart smoke test for warrenmq.

Usage:
    python3 scripts/test_restart.py publish
    # restart the broker
    python3 scripts/test_restart.py consume
"""

import sys

import pika


QUEUE = "restart-test"
BODY = b"survives-restart"


def connect():
    params = pika.ConnectionParameters(
        "localhost", 5672, "/", pika.PlainCredentials("guest", "guest")
    )
    return pika.BlockingConnection(params)


def publish() -> None:
    conn = connect()
    ch = conn.channel()
    ch.queue_declare(queue=QUEUE, durable=True)
    ch.queue_purge(queue=QUEUE)
    ch.confirm_delivery()
    ch.basic_publish(
        exchange="",
        routing_key=QUEUE,
        body=BODY,
        properties=pika.BasicProperties(delivery_mode=2),
    )
    conn.close()
    print("PASS: persistent publish confirmed")


def consume() -> None:
    conn = connect()
    ch = conn.channel()
    received = []

    def on_message(channel, method, _, body):
        if body != BODY:
            raise AssertionError(f"unexpected body: {body!r}")
        received.append(body)
        channel.basic_ack(method.delivery_tag)
        channel.stop_consuming()

    ch.basic_qos(prefetch_count=1)
    ch.basic_consume(queue=QUEUE, on_message_callback=on_message, auto_ack=False)
    conn.call_later(10, ch.stop_consuming)
    ch.start_consuming()
    if received != [BODY]:
        raise AssertionError("message missing after restart")
    conn.close()
    print("PASS: persistent message survived restart")


if __name__ == "__main__":
    if len(sys.argv) != 2 or sys.argv[1] not in {"publish", "consume"}:
        raise SystemExit("usage: test_restart.py publish|consume")
    publish() if sys.argv[1] == "publish" else consume()
