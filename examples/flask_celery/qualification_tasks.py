import os
import time
from pathlib import Path

from billiard.exceptions import SoftTimeLimitExceeded, TimeLimitExceeded
from celery import Task

from celery_app import celery
from database import mark_running, transaction
from tasks import RecordedTask, RetryableTaskError, execute_business_effect


def qualification_checkpoint(task_id: str, phase: str) -> None:
    directory = os.environ["QUALIFICATION_CHECKPOINT_DIR"]
    if not task_id or len(task_id) > 128 or any(
        not (character.isascii() and (character.isalnum() or character in "._:-"))
        for character in task_id
    ):
        raise ValueError("qualification task_id contains unsafe characters")
    checkpoint_directory = Path(directory)
    enabled = checkpoint_directory / f"{task_id}.{phase}.enabled"
    if not enabled.exists():
        return
    checkpoint_directory.mkdir(parents=True, exist_ok=True)
    reached = checkpoint_directory / f"{task_id}.{phase}.reached"
    release = checkpoint_directory / f"{task_id}.{phase}.release"
    with reached.open("w", encoding="utf-8") as marker:
        marker.write("reached\n")
        marker.flush()
        os.fsync(marker.fileno())
    deadline = time.monotonic() + 240
    while not release.exists():
        if time.monotonic() >= deadline:
            raise TimeoutError(f"qualification checkpoint {phase!r} was not released")
        time.sleep(0.05)


class QualificationTask(RecordedTask):
    abstract = True

    def on_failure(self, exc, task_id, args, kwargs, einfo):
        if isinstance(exc, TimeLimitExceeded):
            return Task.on_failure(self, exc, task_id, args, kwargs, einfo)
        return super().on_failure(exc, task_id, args, kwargs, einfo)


@celery.task(
    bind=True,
    base=QualificationTask,
    autoretry_for=(RetryableTaskError,),
    retry_backoff=False,
    retry_jitter=False,
    default_retry_delay=1,
    max_retries=3,
    soft_time_limit=1,
    time_limit=2,
    name="tasks.qualification_fault",
)
def qualification_fault(self, task_id: str, value: str) -> dict:
    del self
    if task_id.startswith("qualification-exception"):
        mark_running(task_id, value)
        raise ValueError("qualification permanent failure")
    if task_id.startswith("qualification-retryable"):
        mark_running(task_id, value)
        with transaction() as connection:
            attempts = connection.execute(
                "SELECT attempts FROM task_executions WHERE task_id = ?", (task_id,)
            ).fetchone()[0]
        if attempts < 3:
            raise RetryableTaskError(f"qualification retry {attempts}")
    if task_id.startswith("qualification-hard-timeout"):
        mark_running(task_id, value)
        try:
            while True:
                time.sleep(0.1)
        except SoftTimeLimitExceeded:
            while True:
                time.sleep(0.1)
    return execute_business_effect(task_id, value, qualification_checkpoint)
