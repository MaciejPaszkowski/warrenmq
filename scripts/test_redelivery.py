"""Consumer-disconnect redelivery smoke test for warrenmq."""

import pika


QUEUE = "redelivery-test"
BODY = b"redeliver-me"


def connect():
    return pika.BlockingConnection(
        pika.ConnectionParameters(
            "localhost", 5672, "/", pika.PlainCredentials("guest", "guest")
        )
    )


publisher = connect()
publish_channel = publisher.channel()
publish_channel.queue_declare(queue=QUEUE, durable=True)
publish_channel.queue_purge(queue=QUEUE)
publish_channel.confirm_delivery()
publish_channel.basic_publish(
    exchange="",
    routing_key=QUEUE,
    body=BODY,
    properties=pika.BasicProperties(delivery_mode=2),
)
publisher.close()

first = connect()
first_channel = first.channel()
first_channel.basic_qos(prefetch_count=1)
first_delivery = []


def receive_without_ack(channel, method, _, body):
    first_delivery.append((method, body))
    channel.stop_consuming()


first_channel.basic_consume(
    queue=QUEUE, on_message_callback=receive_without_ack, auto_ack=False
)
first_channel.start_consuming()
if len(first_delivery) != 1 or first_delivery[0][1] != BODY:
    raise AssertionError("first consumer did not receive the message")
first.close()

second = connect()
second_channel = second.channel()
second_channel.basic_qos(prefetch_count=1)
redelivery = []


def receive_redelivery(channel, method, _, body):
    redelivery.append((method.redelivered, body))
    channel.basic_ack(method.delivery_tag)
    channel.stop_consuming()


second_channel.basic_consume(
    queue=QUEUE, on_message_callback=receive_redelivery, auto_ack=False
)
second_channel.start_consuming()
second.close()

if redelivery != [(True, BODY)]:
    raise AssertionError(f"unexpected redelivery: {redelivery!r}")
print("PASS: unacked message redelivered after consumer disconnect")
