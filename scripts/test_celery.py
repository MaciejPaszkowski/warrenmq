"""Smoke test for warrenmq as a Celery broker.

Requires: pip install celery
Run: python3 scripts/test_celery.py
"""
import sys
import time

from celery import Celery

app = Celery("warrenmqtest", broker="amqp://guest:guest@localhost:5672/%2F", backend="rpc://")


@app.task
def add(x, y):
    return x + y


def main() -> int:
    result = add.delay(2, 3)
    print("sent task, waiting for result...")
    # Worker must be running separately:
    #   celery -A scripts.test_celery worker --loglevel=info
    value = result.get(timeout=30)
    if value != 5:
        print(f"FAIL: expected 5, got {value}", file=sys.stderr)
        return 1
    print(f"PASS: add(2,3) = {value}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
