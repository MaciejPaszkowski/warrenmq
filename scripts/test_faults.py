"""Docker fault test: confirmed messages survive broker SIGKILL and redelivery."""

import argparse
import os
import subprocess
import time
import uuid

import pika


def docker_compose(compose: str, project: str, *arguments: str) -> None:
    subprocess.run(["docker", "compose", "-p", project, "-f", compose, *arguments], check=True)


def connect(deadline: float):
    while True:
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(
                    "localhost", 5672, "/", pika.PlainCredentials("guest", "guest"),
                    socket_timeout=3, blocked_connection_timeout=3,
                )
            )
        except pika.exceptions.AMQPError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.5)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--compose", default="docker/docker-compose.yml")
    parser.add_argument("--project", default="warrenmq-faults")
    parser.add_argument("--count", type=int, default=100)
    args = parser.parse_args()
    docker_compose(args.compose, args.project, "up", "-d", "--build")
    queue = f"fault-{uuid.uuid4().hex[:8]}"
    conn = connect(time.monotonic() + 60)
    channel = conn.channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.confirm_delivery()
    confirmed = set()
    for sequence in range(args.count):
        message_id = f"fault-{sequence}"
        channel.basic_publish(
            exchange="", routing_key=queue, body=message_id.encode(),
            properties=pika.BasicProperties(delivery_mode=2, message_id=message_id),
        )
        confirmed.add(message_id)

    first_delivery = []

    def kill_before_ack(_channel, _method, properties, _body):
        first_delivery.append(properties.message_id)
        docker_compose(args.compose, args.project, "kill", "-s", "SIGKILL", "warrenmq")

    channel.basic_qos(prefetch_count=1)
    channel.basic_consume(queue=queue, on_message_callback=kill_before_ack, auto_ack=False)
    try:
        channel.start_consuming()
    except pika.exceptions.AMQPError:
        pass
    try:
        conn.close()
    except pika.exceptions.AMQPError:
        pass

    docker_compose(args.compose, args.project, "up", "-d", "warrenmq")
    conn = connect(time.monotonic() + 60)
    channel = conn.channel()
    channel.basic_qos(prefetch_count=1)
    received = set()

    def acknowledge(ch, method, properties, _body):
        received.add(properties.message_id)
        ch.basic_ack(method.delivery_tag)
        if confirmed <= received:
            ch.stop_consuming()

    channel.basic_consume(queue=queue, on_message_callback=acknowledge, auto_ack=False)
    conn.call_later(60, channel.stop_consuming)
    channel.start_consuming()
    missing = confirmed - received
    assert not missing, f"confirmed messages missing after SIGKILL: {sorted(missing)[:10]}"
    assert first_delivery[0] in received, "unacknowledged delivery was not redelivered"
    conn.close()
    print(f"PASS: {len(confirmed)} confirmed messages survived broker SIGKILL")


if __name__ == "__main__":
    main()
