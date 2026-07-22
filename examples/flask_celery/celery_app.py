import os
from pathlib import Path
from urllib.parse import quote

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
broker_url = f"amqp://{quote(username, safe='')}:{quote(password, safe='')}@{host}:5672/%2F"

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
        "x-max-length": 10_000,
        "x-overflow": "reject-publish",
    },
)

task_modules = ["tasks"]
if os.getenv("WARRENMQ_QUALIFICATION") == "1":
    task_modules.append("qualification_tasks")
celery = Celery("flask_celery_example", broker=broker_url, include=task_modules)
celery.conf.update(
    accept_content=["json"],
    broker_transport_options={"confirm_publish": True},
    broker_connection_timeout=5,
    broker_connection_retry_on_startup=True,
    task_acks_late=True,
    task_acks_on_failure_or_timeout=False,
    task_default_delivery_mode="persistent",
    task_default_exchange="tasks",
    task_default_exchange_type="direct",
    task_default_queue="tasks",
    task_default_routing_key="tasks",
    task_publish_retry=True,
    task_queues=(task_queue,),
    task_reject_on_worker_lost=True,
    task_serializer="json",
    task_soft_time_limit=270,
    task_time_limit=300,
    worker_concurrency=1,
    worker_enable_remote_control=False,
    worker_prefetch_multiplier=1,
)
