"""Smoke test for warrenmq as a Celery broker without a result backend.

Requires: pip install celery
Run: python3 scripts/test_celery.py
"""
import sys
import time
import uuid
from pathlib import Path

from celery import Celery

app = Celery("warrenmqtest", broker="amqp://guest:guest@localhost:5672/%2F")
app.conf.update(worker_enable_remote_control=False)


@app.task
def add_and_record(x, y, result_path):
    result = x + y
    destination = Path(result_path)
    staging = destination.with_suffix(".tmp")
    staging.write_text(str(result), encoding="utf-8")
    staging.replace(destination)
    return result


def main() -> int:
    result_path = Path(f"/tmp/warrenmq-celery-{uuid.uuid4().hex}.result")
    add_and_record.delay(2, 3, str(result_path))
    print("sent task, waiting for the shared-file test effect...")
    # Worker must be running separately:
    #   celery -A scripts.test_celery worker --without-mingle --without-gossip --loglevel=info
    deadline = time.monotonic() + 30
    while not result_path.exists() and time.monotonic() < deadline:
        time.sleep(0.1)
    if not result_path.exists():
        print("FAIL: task effect was not observed", file=sys.stderr)
        return 1
    value = int(result_path.read_text(encoding="utf-8"))
    result_path.unlink()
    if value != 5:
        print(f"FAIL: expected 5, got {value}", file=sys.stderr)
        return 1
    print(f"PASS: add(2,3) = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
