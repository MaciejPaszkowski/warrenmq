import base64
import hashlib
import hmac
import json
import os
import signal
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pika

from celery_app import celery, host, password, username
from database import (
    claim_submission,
    initialize_database,
    mark_publish_retry,
    mark_published,
    operational_metrics,
    record_dead_letter,
)


stop_event = threading.Event()
task_name = os.getenv("OUTBOX_TASK_NAME", "tasks.apply_business_effect")


def _secret(name: str, default: str = "") -> str:
    path = os.getenv(f"{name}_FILE")
    if path:
        return Path(path).read_text(encoding="utf-8").removesuffix("\n")
    return os.getenv(name, default)


def publish_one() -> bool:
    submission = claim_submission()
    if submission is None:
        return False
    task_id = submission["task_id"]
    try:
        payload = json.loads(submission["payload_json"])
        celery.send_task(
            task_name,
            args=[payload["task_id"], payload["value"]],
            task_id=task_id,
            exchange="tasks",
            routing_key="tasks",
            delivery_mode=2,
            retry=False,
        )
        mark_published(task_id)
        return True
    except Exception as error:
        mark_publish_retry(task_id, submission["publish_attempts"], f"{type(error).__name__}: {error}")
        print(json.dumps({"event": "outbox_publish_failed", "task_id": task_id, "error": str(error)}), flush=True)
        return False


class DeadLetterRecorder:
    def __init__(self) -> None:
        self.connection = None
        self.channel = None

    def close(self) -> None:
        if self.connection is not None and self.connection.is_open:
            self.connection.close()
        self.connection = None
        self.channel = None

    def _connect(self) -> None:
        if self.connection is not None and self.connection.is_open:
            return
        credentials = pika.PlainCredentials(username, password)
        self.connection = pika.BlockingConnection(
            pika.ConnectionParameters(
                host=host,
                port=5672,
                virtual_host="/",
                credentials=credentials,
                heartbeat=60,
                blocked_connection_timeout=5,
                socket_timeout=5,
            )
        )
        self.channel = self.connection.channel()

    def record_one(self) -> bool:
        try:
            self._connect()
            method, properties, body = self.channel.basic_get("tasks.failed", auto_ack=False)
            if method is None:
                return False
            headers = properties.headers or {}
            task_id = headers.get("id") or headers.get("task_id")
            if isinstance(task_id, bytes):
                task_id = task_id.decode("utf-8", errors="strict")
            death = headers.get("x-death") or []
            if not task_id:
                task_id = "unknown-" + hashlib.sha256(body).hexdigest()
                detail = f"message has no task id; x-death={death!r}; body_bytes={len(body)}"
                record_dead_letter(task_id, detail, body)
                self.channel.basic_ack(method.delivery_tag)
                print(
                    json.dumps(
                        {
                            "event": "dlq_recorded_without_task_id",
                            "archive_id": task_id,
                        }
                    ),
                    flush=True,
                )
                return True
            detail = f"delivery limit reached; x-death={death!r}; body_bytes={len(body)}"
            record_dead_letter(str(task_id), detail, body)
            self.channel.basic_ack(method.delivery_tag)
            return True
        except Exception as error:
            print(json.dumps({"event": "dlq_poll_failed", "error": str(error)}), flush=True)
            self.close()
            return False


class MetricsHandler(BaseHTTPRequestHandler):
    username = _secret("OUTBOX_METRICS_USERNAME")
    password = _secret("OUTBOX_METRICS_PASSWORD")

    def do_GET(self):
        if self.path == "/healthz":
            try:
                operational_metrics()
            except Exception:
                self.send_response(503)
                self.end_headers()
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b'{"status":"ok"}')
            return
        if self.path != "/metrics":
            self.send_response(404)
            self.end_headers()
            return
        if not self._authenticated():
            self.send_response(401)
            self.send_header("WWW-Authenticate", 'Basic realm="outbox"')
            self.end_headers()
            return
        metrics = operational_metrics()
        lines = [
            "# TYPE warrenmq_outbox_oldest_pending_age_seconds gauge",
            f"warrenmq_outbox_oldest_pending_age_seconds {metrics['oldest_pending_age_seconds']}",
            "# TYPE warrenmq_task_status gauge",
        ]
        for status in ("pending", "publishing", "published", "running", "retrying", "succeeded", "failed"):
            lines.append(f'warrenmq_task_status{{status="{status}"}} {metrics["statuses"].get(status, 0)}')
        lines.append("# TYPE warrenmq_task_oldest_status_age_seconds gauge")
        for status in ("pending", "publishing", "published", "running", "retrying", "succeeded", "failed"):
            lines.append(
                f'warrenmq_task_oldest_status_age_seconds{{status="{status}"}} '
                f'{metrics["oldest_status_age_seconds"].get(status, 0)}'
            )
        lines.extend(
            [
                "# TYPE warrenmq_task_failure_archive_entries gauge",
                f'warrenmq_task_failure_archive_entries {metrics["failure_archive_entries"]}',
            ]
        )
        body = ("\n".join(lines) + "\n").encode()
        self.send_response(200)
        self.send_header("Content-Type", "text/plain; version=0.0.4")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def _authenticated(self) -> bool:
        if not self.username or not self.password:
            return False
        expected = "Basic " + base64.b64encode(f"{self.username}:{self.password}".encode()).decode()
        return hmac.compare_digest(self.headers.get("Authorization", ""), expected)

    def log_message(self, format, *args):
        del format, args


def main() -> None:
    initialize_database()
    signal.signal(signal.SIGTERM, lambda *_: stop_event.set())
    signal.signal(signal.SIGINT, lambda *_: stop_event.set())
    metrics_server = ThreadingHTTPServer(("0.0.0.0", int(os.getenv("OUTBOX_METRICS_PORT", "9108"))), MetricsHandler)
    metrics_thread = threading.Thread(target=metrics_server.serve_forever, daemon=True)
    metrics_thread.start()
    recorder = DeadLetterRecorder()
    try:
        while not stop_event.is_set():
            did_work = publish_one()
            did_work = recorder.record_one() or did_work
            if not did_work:
                stop_event.wait(0.5)
    finally:
        recorder.close()
        metrics_server.shutdown()
        metrics_server.server_close()


if __name__ == "__main__":
    main()
