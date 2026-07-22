import json
import tempfile
import time
import unittest
from contextlib import closing
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

import database
import outbox
import tasks
import web


class SubmissionTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        database.DATABASE_PATH = Path(self.temporary.name) / "tasks.db"
        database.initialize_database()

    def tearDown(self):
        self.temporary.cleanup()

    def test_http_idempotency_conflict_and_status(self):
        client = web.app.test_client()
        first = client.post(
            "/tasks", json={"task_id": "stable-id", "value": "first"}
        )
        self.assertEqual(first.status_code, 202)
        self.assertEqual(first.headers["Location"], "/tasks/stable-id")
        duplicate = client.post(
            "/tasks", json={"task_id": "stable-id", "value": "first"}
        )
        self.assertEqual(duplicate.status_code, 202)
        conflict = client.post(
            "/tasks", json={"task_id": "stable-id", "value": "second"}
        )
        self.assertEqual(conflict.status_code, 409)
        status = client.get("/tasks/stable-id")
        self.assertEqual(status.status_code, 200)
        self.assertEqual(status.get_json()["status"], "pending")

    def test_capacity_counts_all_active_submissions(self):
        outcome, _ = database.submit_task("first", "value", max_active=1)
        self.assertEqual(outcome, "created")
        outcome, record = database.submit_task("second", "value", max_active=1)
        self.assertEqual(outcome, "capacity")
        self.assertEqual(record["active"], 1)

    def test_task_id_rejects_header_and_path_injection(self):
        client = web.app.test_client()
        for task_id in ("path/segment", "header\r\nvalue"):
            response = client.post("/tasks", json={"task_id": task_id, "value": "value"})
            self.assertEqual(response.status_code, 400)

    def test_value_limit_leaves_room_for_celery_serialization(self):
        response = web.app.test_client().post(
            "/tasks", json={"task_id": "large", "value": "x" * 20_001}
        )
        self.assertEqual(response.status_code, 413)

    def test_confirm_before_database_update_is_safe_to_repeat(self):
        database.submit_task("stable-id", "value")
        claimed = database.claim_submission(lease_seconds=1)
        self.assertEqual(claimed["task_id"], "stable-id")
        with database.transaction() as connection:
            connection.execute(
                "UPDATE task_submissions SET lease_until = ? WHERE task_id = ?",
                (time.time() - 1, "stable-id"),
            )
        with mock.patch.object(outbox.celery, "send_task") as send_task:
            self.assertTrue(outbox.publish_one())
            send_task.assert_called_once()
        record = database.get_task("stable-id")
        self.assertEqual(record["status"], "published")
        with closing(database._connect()) as connection:
            payload = connection.execute(
                "SELECT payload_json FROM task_submissions WHERE task_id = 'stable-id'"
            ).fetchone()[0]
        self.assertIsNone(payload)
        first = tasks.apply_business_effect.run("stable-id", "value")
        second = tasks.apply_business_effect.run("stable-id", "value")
        self.assertEqual(first, second)
        with closing(database._connect()) as connection:
            effects = connection.execute("SELECT COUNT(*) FROM business_effects").fetchone()[0]
        self.assertEqual(effects, 1)

    def test_final_failure_is_visible_in_status_database(self):
        database.submit_task("failed-id", "value")
        database.mark_failed("failed-id", "application", "permanent failure")
        record = database.get_task("failed-id")
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error"]["kind"], "application")
        self.assertIn("permanent failure", record["error"]["message"])

    def test_celery_failure_callback_records_final_state(self):
        database.submit_task("callback-id", "expected")
        result = tasks.apply_business_effect.apply(
            args=("callback-id", "different"), task_id="callback-id", throw=False
        )
        self.assertTrue(result.failed())
        record = database.get_task("callback-id")
        self.assertEqual(record["status"], "failed")
        self.assertEqual(record["error"]["kind"], "application")

    def test_late_dead_letter_cannot_overwrite_success(self):
        database.submit_task("succeeded-id", "value")
        result = tasks.apply_business_effect.run("succeeded-id", "value")
        database.mark_failed("succeeded-id", "delivery_limit", "late duplicate")
        record = database.get_task("succeeded-id")
        self.assertEqual(record["status"], "succeeded")
        self.assertEqual(record["result"], result)

    def test_redelivery_cannot_reexecute_final_failure(self):
        database.submit_task("terminal-failure", "value")
        database.mark_failed("terminal-failure", "application", "original failure")
        result = tasks.apply_business_effect.apply(
            args=("terminal-failure", "value"),
            task_id="terminal-failure",
            throw=False,
        )
        self.assertTrue(result.failed())
        record = database.get_task("terminal-failure")
        self.assertEqual(record["status"], "failed")
        self.assertIn("original failure", record["error"]["message"])
        with closing(database._connect()) as connection:
            effects = connection.execute(
                "SELECT COUNT(*) FROM business_effects WHERE task_id = ?",
                ("terminal-failure",),
            ).fetchone()[0]
        self.assertEqual(effects, 0)

    def test_dead_letter_is_archived_before_final_status(self):
        database.submit_task("dead-id", "value")
        database.record_dead_letter("dead-id", "x-death details", b"raw celery body")
        record = database.get_task("dead-id")
        self.assertEqual(record["status"], "failed")
        with closing(database._connect()) as connection:
            failure = connection.execute(
                "SELECT kind, message_body FROM task_failures WHERE task_id = ?",
                ("dead-id",),
            ).fetchone()
        self.assertEqual(failure["kind"], "delivery_limit")
        self.assertEqual(failure["message_body"], b"raw celery body")
        self.assertEqual(database.operational_metrics()["failure_archive_entries"], 1)

    def test_dead_letter_without_task_id_is_archived_and_acknowledged(self):
        class FakeChannel:
            acknowledged = None

            def basic_get(self, queue, auto_ack):
                self.queue = queue
                self.auto_ack = auto_ack
                return SimpleNamespace(delivery_tag=7), SimpleNamespace(headers={}), b"unknown"

            def basic_ack(self, delivery_tag):
                self.acknowledged = delivery_tag

        channel = FakeChannel()
        recorder = outbox.DeadLetterRecorder()
        recorder.connection = SimpleNamespace(is_open=True)
        recorder.channel = channel
        self.assertTrue(recorder.record_one())
        self.assertEqual(channel.acknowledged, 7)
        self.assertEqual(database.operational_metrics()["failure_archive_entries"], 1)

    def test_payload_is_canonical(self):
        payload, digest = database.canonical_payload("id", "value")
        self.assertEqual(json.loads(payload), {"task_id": "id", "value": "value"})
        self.assertEqual(len(digest), 64)


if __name__ == "__main__":
    unittest.main()
