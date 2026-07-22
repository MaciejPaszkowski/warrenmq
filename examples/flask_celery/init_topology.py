from kombu import Connection, Exchange, Queue

from celery_app import broker_url


with Connection(broker_url) as connection:
    channel = connection.channel()
    dlx = Exchange("tasks.dlx", type="direct", durable=True)
    failed = Queue(
        "tasks.failed",
        exchange=dlx,
        routing_key="failed",
        durable=True,
        queue_arguments={"x-max-length": 10_000, "x-overflow": "reject-publish"},
    )
    tasks = Queue(
        "tasks",
        exchange=Exchange("tasks", type="direct", durable=True),
        routing_key="tasks",
        durable=True,
        queue_arguments={
            "x-dead-letter-exchange": "tasks.dlx",
            "x-dead-letter-routing-key": "failed",
            "x-delivery-limit": 5,
            "x-max-length": 10_000,
            "x-overflow": "reject-publish",
        },
    )
    dlx(channel).declare()
    failed(channel).declare()
    tasks(channel).declare()
