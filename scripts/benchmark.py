"""Throughput benchmark for warrenmq.

Requires: pip install pika
Run: python3 scripts/benchmark.py
"""
import time
import pika


def main() -> None:
    params = pika.ConnectionParameters("localhost", 5672)
    conn = pika.BlockingConnection(params)
    ch = conn.channel()
    ch.queue_declare(queue="bench", durable=True)
    ch.queue_purge("bench")

    n = 20000
    body = b"x" * 64
    props = pika.BasicProperties(delivery_mode=2)
    t0 = time.perf_counter()
    for _ in range(n):
        ch.basic_publish(exchange="", routing_key="bench", body=body, properties=props)
    t1 = time.perf_counter()
    print(f"published {n} messages in {t1-t0:.3f}s -> {n/(t1-t0):.0f} msg/s")

    received = 0
    def on_msg(ch_, method, properties, body):
        nonlocal received
        received += 1
        ch_.basic_ack(method.delivery_tag)
        if received >= n:
            ch_.stop_consuming()

    ch.basic_qos(prefetch_count=256)
    t2 = time.perf_counter()
    ch.basic_consume(queue="bench", on_message_callback=on_msg)
    ch.start_consuming()
    t3 = time.perf_counter()
    print(f"consumed {received} messages in {t3-t2:.3f}s -> {received/(t3-t2):.0f} msg/s")
    conn.close()


if __name__ == "__main__":
    main()
