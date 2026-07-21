"""Duration-based publish/consume qualification workload for warrenmq."""

import argparse
import os
import time
import uuid

import pika


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--hours", type=float, default=24.0)
    parser.add_argument("--batch", type=int, default=100)
    args = parser.parse_args()
    credentials = pika.PlainCredentials(
        os.getenv("WARRENMQ_USERNAME", "guest"), os.getenv("WARRENMQ_PASSWORD", "guest")
    )
    connection = pika.BlockingConnection(
        pika.ConnectionParameters(os.getenv("WARRENMQ_HOST", "localhost"), 5672, "/", credentials)
    )
    channel = connection.channel()
    queue = f"soak-{uuid.uuid4().hex[:8]}"
    channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()
    deadline = time.monotonic() + args.hours * 3600
    confirmed = 0
    consumed = 0
    while time.monotonic() < deadline:
        expected = set()
        for _ in range(args.batch):
            message_id = str(uuid.uuid4())
            channel.basic_publish(
                exchange="", routing_key=queue, body=message_id.encode(),
                properties=pika.BasicProperties(delivery_mode=2, message_id=message_id),
            )
            expected.add(message_id)
            confirmed += 1
        received = set()

        def consume(ch, method, properties, _body):
            nonlocal consumed
            if properties.message_id in received:
                raise AssertionError(f"duplicate effect candidate: {properties.message_id}")
            received.add(properties.message_id)
            consumed += 1
            ch.basic_ack(method.delivery_tag)
            if received == expected:
                ch.stop_consuming()

        channel.basic_qos(prefetch_count=1)
        tag = channel.basic_consume(queue=queue, on_message_callback=consume, auto_ack=False)
        channel.start_consuming()
        channel.basic_cancel(tag)
        assert received == expected, f"missing IDs: {expected - received}"
        print({"confirmed": confirmed, "consumed": consumed, "remaining_seconds": max(0, int(deadline-time.monotonic()))})
    connection.close()
    print(f"PASS: soak completed with {confirmed} confirmed and {consumed} consumed messages")


if __name__ == "__main__":
    main()
