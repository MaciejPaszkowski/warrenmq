import os
import sqlite3
import tempfile
import unittest
from contextlib import closing


class IdempotencyTest(unittest.TestCase):
    def test_duplicate_delivery_reuses_committed_result(self):
        with tempfile.TemporaryDirectory() as directory:
            os.environ["DATABASE_PATH"] = os.path.join(directory, "tasks.db")
            import database
            import tasks

            database.DATABASE_PATH = database.Path(os.environ["DATABASE_PATH"])
            database.initialize_database()
            first = tasks.apply_business_effect.run("stable-id", "first")
            second = tasks.apply_business_effect.run("stable-id", "first")
            self.assertEqual(first, second)
            with self.assertRaises(tasks.IdempotencyConflict):
                tasks.apply_business_effect.run("stable-id", "second")
            with closing(sqlite3.connect(database.DATABASE_PATH)) as connection:
                effects = connection.execute("SELECT task_id, value FROM business_effects").fetchall()
                executions = connection.execute("SELECT task_id, status FROM task_executions").fetchall()
            self.assertEqual(effects, [("stable-id", "first")])
            self.assertEqual(executions, [("stable-id", "succeeded")])


if __name__ == "__main__":
    unittest.main()
