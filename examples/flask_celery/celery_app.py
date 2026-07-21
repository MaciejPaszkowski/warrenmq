import os
from pathlib import Path

from celery import Celery
from kombu import Exchange, Queue


def _secret(name: str, default: str = "") -> str:
    path = os.getenv(f"{name}_FILE")
    if path:
        return Path(path).read_text(encoding="utf-8").removesuffix("\n")
    return os.getenv(name, default)


username = _secret("BROKER_USERNAME", "guest")
password = _secret("BROKER_PASSWORD", "guest")
host = os.getenv("BROKER_HOST", "127.0.0.1")
broker_url = f"amqp://{username}:{password}@{host}:5672/%2F"

task_exchange = Exchange("tasks", type="direct", durable=True)
task_queue = Queue(
    "tasks",
    exchange=task_exchange,
    routing_key="tasks",
    durable=True,
    queue_arguments={
        "x-dead-letter-exchange": "tasks.dlx",
        "x-dead-letter-routing-key": "failed",
        "x-delivery-limit": 5,
    },
)

celery = Celery("flask_celery_example", broker=broker_url, include=["tasks"])
celery.conf.update(
    accept_content=["json"],
    broker_transport_options={"confirm_publish": True},
    task_acks_late=True,
    task_default_delivery_mode="persistent",
    task_default_exchange="tasks",
    task_default_exchange_type="direct",
    task_default_queue="tasks",
    task_default_routing_key="tasks",
    task_publish_retry=True,
    task_queues=(task_queue,),
    task_reject_on_worker_lost=True,
    task_serializer="json",
    worker_concurrency=1,
    worker_prefetch_multiplier=1,
)
