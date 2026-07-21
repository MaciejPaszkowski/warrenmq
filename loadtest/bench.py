"""Load test for warrenmq (AMQP 0.9.1 broker).

Publishes and consumes a large number of messages, measuring throughput
and end-to-end latency. Works against warrenmq (or RabbitMQ) over AMQP 0.9.1
using the pika library.

Usage:
    python3 bench.py --count 100000 --producers 4 --consumers 4
    python3 bench.py --broker amqp://guest:guest@localhost:5672/%2F --durable

Requires: pip install -r requirements.txt
"""
import argparse
import json
import statistics
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor

import pika


def make_connection(broker_url):
    params = pika.URLParameters(broker_url)
    return pika.BlockingConnection(params)


def wait_for_broker(broker_url, timeout=30):
    deadline = time.time() + timeout
    while time.time() < deadline:
        try:
            c = make_connection(broker_url)
            c.close()
            return True
        except Exception:
            time.sleep(0.5)
    return False


def declare_queue(broker_url, queue, durable):
    c = make_connection(broker_url)
    ch = c.channel()
    ch.queue_declare(queue=queue, durable=durable)
    ch.queue_purge(queue)
    c.close()


# ---- Producer phase ----

def producer(broker_url, queue, count, size, durable, idx, results):
    body = b"x" * size
    conn = make_connection(broker_url)
    ch = conn.channel()
    props = pika.BasicProperties(delivery_mode=2 if durable else 1,
                                 content_type="application/octet-stream")
    t0 = time.perf_counter()
    for i in range(count):
        ch.basic_publish(exchange="", routing_key=queue, body=body, properties=props)
    conn.close()
    t1 = time.perf_counter()
    results[idx] = (count, t1 - t0)


def run_producers(broker_url, queue, total, producers, size, durable):
    per = total // producers
    rem = total - per * producers
    counts = [per + (1 if i < rem else 0) for i in range(producers)]
    results = [None] * producers
    threads = []
    t0 = time.perf_counter()
    with ThreadPoolExecutor(max_workers=producers) as ex:
        futs = [ex.submit(producer, broker_url, queue, counts[i], size, durable, i, results)
                for i in range(producers)]
        for f in futs:
            f.result()
    t1 = time.perf_counter()
    return total, t1 - t0, results


# ---- Consumer phase ----

def consumer(broker_url, queue, target, idx, counter, lock, stop_event):
    conn = make_connection(broker_url)
    ch = conn.channel()
    ch.basic_qos(prefetch_count=256)

    def on_msg(_ch, method, _props, _body):
        with lock:
            counter[0] += 1
            done = counter[0] >= target
        _ch.basic_ack(method.delivery_tag)
        if done:
            stop_event.set()
            _ch.stop_consuming()

    ch.basic_consume(queue=queue, on_message_callback=on_msg)
    # timeout: stop after 60s if messages stop arriving
    deadline = time.time() + 60
    while not stop_event.is_set() and time.time() < deadline:
        conn.process_data_events(time_limit=0.2)
    conn.close()


def run_consumers(broker_url, queue, total, consumers):
    counter = [0]
    lock = threading.Lock()
    stop_event = threading.Event()
    t0 = time.perf_counter()
    threads = []
    for i in range(consumers):
        t = threading.Thread(target=consumer, args=(broker_url, queue, total, i, counter, lock, stop_event))
        t.start()
        threads.append(t)
    for t in threads:
        t.join(timeout=120)
    t1 = time.perf_counter()
    return counter[0], t1 - t0


# ---- Latency phase ----

def run_latency(broker_url, queue, samples, size, durable):
    """Measures end-to-end latency: publish -> consume -> ack. Uses two
    separate connections (pika BlockingConnection is not thread-safe)."""
    latencies = []
    lat_queue = queue + ".lat"

    cons_conn = make_connection(broker_url)
    ch_cons = cons_conn.channel()
    ch_cons.queue_declare(queue=lat_queue, durable=False)
    ch_cons.queue_purge(lat_queue)
    ch_cons.basic_qos(prefetch_count=1)
    received = []

    def on_msg(_ch, method, props, body):
        sent_ms = props.headers.get("ts", 0) if props.headers else 0
        if sent_ms:
            latencies.append((time.time() * 1000.0 - float(sent_ms)))
        _ch.basic_ack(method.delivery_tag)
        received.append(1)
        if len(received) >= samples:
            _ch.stop_consuming()

    ch_cons.basic_consume(queue=lat_queue, on_message_callback=on_msg)
    cons_thread = threading.Thread(target=ch_cons.start_consuming, daemon=True)
    cons_thread.start()
    time.sleep(0.3)

    pub_conn = make_connection(broker_url)
    ch_pub = pub_conn.channel()
    body = b"y" * size
    for i in range(samples):
        props = pika.BasicProperties(delivery_mode=2 if durable else 1,
                                     headers={"ts": int(time.time() * 1000)})
        ch_pub.basic_publish(exchange="", routing_key=lat_queue, body=body, properties=props)

    cons_thread.join(timeout=30)
    pub_conn.close()
    cons_conn.close()
    return latencies


def pct(values, p):
    if not values:
        return 0.0
    s = sorted(values)
    k = int(len(s) * p / 100.0)
    if k >= len(s):
        k = len(s) - 1
    return s[k]


def main():
    ap = argparse.ArgumentParser(description="warrenmq load test")
    ap.add_argument("--broker", default="amqp://guest:guest@localhost:5672/%2F")
    ap.add_argument("--queue", default="loadtest")
    ap.add_argument("--count", type=int, default=10000, help="number of messages")
    ap.add_argument("--size", type=int, default=64, help="payload size in bytes")
    ap.add_argument("--producers", type=int, default=1)
    ap.add_argument("--consumers", type=int, default=1)
    ap.add_argument("--durable", action="store_true", default=True)
    ap.add_argument("--transient", action="store_true", help="non-persistent messages")
    ap.add_argument("--latency-samples", type=int, default=200)
    ap.add_argument("--json", action="store_true", help="emit result as JSON")
    args = ap.parse_args()

    durable = args.durable and not args.transient

    print(f"warrenmq load test", file=sys.stderr)
    print(f"  broker:    {args.broker}", file=sys.stderr)
    print(f"  queue:     {args.queue} (durable={durable})", file=sys.stderr)
    print(f"  count:     {args.count} msgs, size={args.size}B", file=sys.stderr)
    print(f"  producers: {args.producers}, consumers: {args.consumers}", file=sys.stderr)

    if not wait_for_broker(args.broker, timeout=15):
        print("ERROR: broker unreachable", file=sys.stderr)
        return 1

    declare_queue(args.broker, args.queue, durable)

    # 1) publish
    n, pt, p_res = run_producers(args.broker, args.queue, args.count, args.producers,
                                  args.size, durable)
    pub_rate = n / pt if pt > 0 else 0
    print(f"[publish] {n} msgs in {pt:.3f}s -> {pub_rate:,.0f} msg/s", file=sys.stderr)

    # 2) consume
    cn, ct = run_consumers(args.broker, args.queue, args.count, args.consumers)
    cons_rate = cn / ct if ct > 0 else 0
    print(f"[consume] {cn} msgs in {ct:.3f}s -> {cons_rate:,.0f} msg/s", file=sys.stderr)

    # 3) latency
    lat = run_latency(args.broker, args.queue, args.latency_samples, args.size, durable)
    if lat:
        lat_avg = statistics.mean(lat)
        lat_p50 = pct(lat, 50)
        lat_p95 = pct(lat, 95)
        lat_p99 = pct(lat, 99)
    else:
        lat_avg = lat_p50 = lat_p95 = lat_p99 = 0.0
    print(f"[latency] avg={lat_avg:.2f}ms p50={lat_p50:.2f}ms p95={lat_p95:.2f}ms p99={lat_p99:.2f}ms",
          file=sys.stderr)

    result = {
        "broker": args.broker,
        "count": args.count,
        "size_bytes": args.size,
        "producers": args.producers,
        "consumers": args.consumers,
        "durable": durable,
        "publish": {"messages": n, "seconds": pt, "msg_per_sec": pub_rate},
        "consume": {"messages": cn, "seconds": ct, "msg_per_sec": cons_rate},
        "latency_ms": {
            "avg": round(lat_avg, 3), "p50": round(lat_p50, 3),
            "p95": round(lat_p95, 3), "p99": round(lat_p99, 3),
            "samples": len(lat),
        },
    }

    if args.json:
        print(json.dumps(result, indent=2))
    else:
        print("\n=== REPORT ===")
        print(f"Publish: {pub_rate:,.0f} msg/s  ({n} msgs / {pt:.3f}s)")
        print(f"Consume: {cons_rate:,.0f} msg/s  ({cn} msgs / {ct:.3f}s)")
        print(f"Latency avg={lat_avg:.2f}ms  p50={lat_p50:.2f}ms  p95={lat_p95:.2f}ms  p99={lat_p99:.2f}ms")
    return 0


if __name__ == "__main__":
    sys.exit(main())
