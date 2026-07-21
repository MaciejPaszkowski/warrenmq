import json

from celery_app import celery
from database import initialize_database, transaction


class RetryableTaskError(Exception):
    pass


@celery.task(
    bind=True,
    autoretry_for=(RetryableTaskError,),
    retry_backoff=True,
    retry_jitter=True,
    max_retries=3,
    name="tasks.apply_business_effect",
)
def apply_business_effect(self, task_id: str, value: str) -> dict:
    initialize_database()
    with transaction() as connection:
        previous = connection.execute(
            "SELECT result FROM task_executions WHERE task_id = ? AND status = 'succeeded'",
            (task_id,),
        ).fetchone()
        if previous is not None:
            return json.loads(previous["result"])

        result = {"task_id": task_id, "stored_value": value}
        connection.execute(
            "INSERT OR IGNORE INTO business_effects(task_id, value) VALUES (?, ?)",
            (task_id, value),
        )
        connection.execute(
            """
            INSERT INTO task_executions(task_id, status, result, updated_at)
            VALUES (?, 'succeeded', ?, CURRENT_TIMESTAMP)
            ON CONFLICT(task_id) DO UPDATE SET
                status = 'succeeded', result = excluded.result, updated_at = CURRENT_TIMESTAMP
            """,
            (task_id, json.dumps(result, sort_keys=True)),
        )
        return result
