import json
import time

from celery import Task

from celery_app import celery
from database import (
    canonical_payload,
    initialize_database,
    mark_failed,
    mark_retrying,
    mark_running,
    transaction,
)


class RetryableTaskError(Exception):
    pass


class IdempotencyConflict(Exception):
    pass


class PreviouslyFailedTask(Exception):
    pass


class RecordedTask(Task):
    abstract = True

    def on_retry(self, exc, task_id, args, kwargs, einfo):
        mark_retrying(task_id, f"{type(exc).__name__}: {exc}")
        super().on_retry(exc, task_id, args, kwargs, einfo)

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        mark_failed(task_id, "application", f"{type(exc).__name__}: {exc}")
        super().on_failure(exc, task_id, args, kwargs, einfo)


@celery.task(
    bind=True,
    base=RecordedTask,
    autoretry_for=(RetryableTaskError,),
    retry_backoff=True,
    retry_jitter=True,
    max_retries=3,
    soft_time_limit=270,
    time_limit=300,
    name="tasks.apply_business_effect",
)
def apply_business_effect(self, task_id: str, value: str) -> dict:
    del self
    return execute_business_effect(task_id, value)


def execute_business_effect(task_id: str, value: str, checkpoint=None) -> dict:
    initialize_database()
    state, previous_result = mark_running(task_id, value)
    if state == "conflict":
        raise IdempotencyConflict(f"task_id {task_id!r} was used with a different payload")
    if state == "succeeded" and previous_result is not None:
        return json.loads(previous_result)
    if state == "failed":
        raise PreviouslyFailedTask(f"task_id {task_id!r} already reached final failure")

    _, payload_hash = canonical_payload(task_id, value)
    result = {"task_id": task_id, "stored_value": value}
    encoded_result = json.dumps(result, sort_keys=True)
    completed_at = time.time()
    with transaction() as connection:
        previous = connection.execute(
            "SELECT result FROM task_executions WHERE task_id = ? AND status = 'succeeded'",
            (task_id,),
        ).fetchone()
        if previous is not None:
            return json.loads(previous["result"])
        if checkpoint is not None:
            checkpoint(task_id, "in_transaction")
        existing_effect = connection.execute(
            "SELECT value FROM business_effects WHERE task_id = ?", (task_id,)
        ).fetchone()
        if existing_effect is not None and existing_effect["value"] != value:
            raise IdempotencyConflict(
                f"business effect for task_id {task_id!r} has a different payload"
            )
        connection.execute(
            "INSERT OR IGNORE INTO business_effects(task_id, value) VALUES (?, ?)",
            (task_id, value),
        )
        connection.execute(
            """
            INSERT INTO task_executions(task_id, status, result, payload_hash, attempts, updated_at)
            VALUES (?, 'succeeded', ?, ?, 1, CURRENT_TIMESTAMP)
            ON CONFLICT(task_id) DO UPDATE SET
                status = 'succeeded', result = excluded.result,
                payload_hash = excluded.payload_hash, error = NULL,
                updated_at = CURRENT_TIMESTAMP
            """,
            (task_id, encoded_result, payload_hash),
        )
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'succeeded', result_json = ?, error_json = NULL,
                   last_error = NULL, updated_at = ?
             WHERE task_id = ?
            """,
            (encoded_result, completed_at, task_id),
        )
    if checkpoint is not None:
        checkpoint(task_id, "after_commit")
    return result
