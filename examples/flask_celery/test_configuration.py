import os
import sqlite3
import tempfile
import unittest
from pathlib import Path

import celery_app
import database


class ConfigurationTest(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        database.DATABASE_PATH = Path(self.temporary.name) / "tasks.db"
        database._initialized_path = None

    def tearDown(self):
        self.temporary.cleanup()

    def test_late_ack_timeout_and_delivery_configuration(self):
        self.assertTrue(celery_app.celery.conf.task_acks_late)
        self.assertFalse(celery_app.celery.conf.task_acks_on_failure_or_timeout)
        self.assertTrue(celery_app.celery.conf.task_reject_on_worker_lost)
        self.assertEqual(celery_app.celery.conf.worker_prefetch_multiplier, 1)
        self.assertEqual(celery_app.task_queue.queue_arguments["x-delivery-limit"], 5)

    def test_new_database_uses_schema_version_one(self):
        database.initialize_database()
        with sqlite3.connect(database.DATABASE_PATH) as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
        self.assertEqual(version, 1)

    def test_existing_version_zero_database_is_upgraded(self):
        with sqlite3.connect(database.DATABASE_PATH) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 0)
        database.initialize_database()
        with sqlite3.connect(database.DATABASE_PATH) as connection:
            version = connection.execute("PRAGMA user_version").fetchone()[0]
        self.assertEqual(version, 1)

    def test_unknown_schema_version_is_rejected(self):
        with sqlite3.connect(database.DATABASE_PATH) as connection:
            connection.execute("PRAGMA user_version=2")
        with self.assertRaisesRegex(RuntimeError, "unsupported application database schema"):
            database.initialize_database()

    def test_production_configuration_does_not_register_qualification_module(self):
        self.assertNotEqual(os.getenv("WARRENMQ_QUALIFICATION"), "1")
        self.assertNotIn("qualification_tasks", celery_app.task_modules)


if __name__ == "__main__":
    unittest.main()
