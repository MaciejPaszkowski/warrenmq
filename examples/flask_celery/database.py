from __future__ import annotations

import hashlib
import json
import os
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from pathlib import Path
from typing import Any


DATABASE_PATH = Path(os.getenv("DATABASE_PATH", "/data/tasks.db"))
SCHEMA_VERSION = 1
ACTIVE_STATUSES = ("pending", "publishing", "published", "running", "retrying")
_initialization_lock = threading.Lock()
_initialized_path: Path | None = None


def _connect() -> sqlite3.Connection:
    connection = sqlite3.connect(DATABASE_PATH, timeout=30, isolation_level=None)
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA busy_timeout = 30000")
    connection.execute("PRAGMA synchronous = FULL")
    return connection


def _add_column(connection: sqlite3.Connection, table: str, definition: str) -> None:
    name = definition.split()[0]
    columns = {row[1] for row in connection.execute(f"PRAGMA table_info({table})")}
    if name not in columns:
        connection.execute(f"ALTER TABLE {table} ADD COLUMN {definition}")


def initialize_database() -> None:
    global _initialized_path
    path = DATABASE_PATH.absolute()
    if _initialized_path == path:
        return
    with _initialization_lock:
        if _initialized_path == path:
            return
        DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
        with closing(_connect()) as connection:
            schema_version = connection.execute("PRAGMA user_version").fetchone()[0]
            if schema_version not in (0, SCHEMA_VERSION):
                raise RuntimeError(
                    f"unsupported application database schema {schema_version}; "
                    f"expected {SCHEMA_VERSION}"
                )
            connection.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE IF NOT EXISTS task_submissions (
                    task_id TEXT PRIMARY KEY,
                    payload_json TEXT,
                    payload_hash TEXT NOT NULL,
                    status TEXT NOT NULL,
                    publish_attempts INTEGER NOT NULL DEFAULT 0,
                    execution_attempts INTEGER NOT NULL DEFAULT 0,
                    next_publish_at REAL NOT NULL DEFAULT 0,
                    lease_until REAL,
                    last_error TEXT,
                    result_json TEXT,
                    error_json TEXT,
                    created_at REAL NOT NULL,
                    updated_at REAL NOT NULL
                );
                CREATE INDEX IF NOT EXISTS task_submissions_publish_idx
                    ON task_submissions(status, next_publish_at, created_at);
                CREATE TABLE IF NOT EXISTS task_executions (
                    task_id TEXT PRIMARY KEY,
                    status TEXT NOT NULL,
                    result TEXT,
                    updated_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS business_effects (
                    task_id TEXT PRIMARY KEY,
                    value TEXT NOT NULL,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                CREATE TABLE IF NOT EXISTS task_failures (
                    task_id TEXT PRIMARY KEY,
                    kind TEXT NOT NULL,
                    detail TEXT NOT NULL,
                    message_body BLOB,
                    created_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP
                );
                """
            )
            _add_column(connection, "task_executions", "payload_hash TEXT")
            _add_column(connection, "task_executions", "error TEXT")
            _add_column(connection, "task_executions", "attempts INTEGER NOT NULL DEFAULT 0")
            if schema_version == 0:
                connection.execute(f"PRAGMA user_version={SCHEMA_VERSION}")
        _initialized_path = path


@contextmanager
def transaction():
    connection = _connect()
    try:
        connection.execute("BEGIN IMMEDIATE")
        yield connection
        connection.commit()
    except Exception:
        connection.rollback()
        raise
    finally:
        connection.close()


def canonical_payload(task_id: str, value: str) -> tuple[str, str]:
    payload = json.dumps(
        {"task_id": task_id, "value": value},
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    )
    return payload, hashlib.sha256(payload.encode("utf-8")).hexdigest()


def submit_task(task_id: str, value: str, max_active: int = 10_000) -> tuple[str, dict[str, Any]]:
    initialize_database()
    payload, payload_hash = canonical_payload(task_id, value)
    now = time.time()
    with transaction() as connection:
        existing = connection.execute(
            "SELECT * FROM task_submissions WHERE task_id = ?", (task_id,)
        ).fetchone()
        if existing is not None:
            record = dict(existing)
            if record["payload_hash"] != payload_hash:
                return "conflict", record
            return "existing", record
        placeholders = ",".join("?" for _ in ACTIVE_STATUSES)
        active = connection.execute(
            f"SELECT COUNT(*) FROM task_submissions WHERE status IN ({placeholders})",
            ACTIVE_STATUSES,
        ).fetchone()[0]
        if active >= max_active:
            return "capacity", {"active": active}
        connection.execute(
            """
            INSERT INTO task_submissions(
                task_id, payload_json, payload_hash, status,
                next_publish_at, created_at, updated_at
            ) VALUES (?, ?, ?, 'pending', ?, ?, ?)
            """,
            (task_id, payload, payload_hash, now, now, now),
        )
        return "created", {
            "task_id": task_id,
            "payload_hash": payload_hash,
            "status": "pending",
            "created_at": now,
            "updated_at": now,
        }


def get_task(task_id: str) -> dict[str, Any] | None:
    initialize_database()
    with closing(_connect()) as connection:
        row = connection.execute(
            """
            SELECT task_id, payload_hash, status, publish_attempts,
                   execution_attempts, last_error, result_json, error_json,
                   created_at, updated_at
              FROM task_submissions WHERE task_id = ?
            """,
            (task_id,),
        ).fetchone()
    if row is None:
        return None
    result = dict(row)
    if result["result_json"]:
        result["result"] = json.loads(result.pop("result_json"))
    else:
        result.pop("result_json")
    if result["error_json"]:
        result["error"] = json.loads(result.pop("error_json"))
    else:
        result.pop("error_json")
    return result


def claim_submission(lease_seconds: int = 30) -> dict[str, Any] | None:
    initialize_database()
    now = time.time()
    with transaction() as connection:
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'pending', lease_until = NULL, updated_at = ?
             WHERE status = 'publishing' AND lease_until < ?
            """,
            (now, now),
        )
        row = connection.execute(
            """
            SELECT task_id, payload_json, payload_hash, publish_attempts
              FROM task_submissions
             WHERE status = 'pending' AND next_publish_at <= ?
             ORDER BY created_at LIMIT 1
            """,
            (now,),
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'publishing', lease_until = ?,
                   publish_attempts = publish_attempts + 1, updated_at = ?
             WHERE task_id = ?
            """,
            (now + lease_seconds, now, row["task_id"]),
        )
        claimed = dict(row)
        claimed["publish_attempts"] += 1
        return claimed


def mark_published(task_id: str) -> None:
    now = time.time()
    with transaction() as connection:
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'published', payload_json = NULL, lease_until = NULL,
                   last_error = NULL, updated_at = ?
             WHERE task_id = ? AND status = 'publishing'
            """,
            (now, task_id),
        )


def mark_publish_retry(task_id: str, attempt: int, error: str) -> None:
    now = time.time()
    delay = min(60, 2 ** min(max(attempt - 1, 0), 6))
    with transaction() as connection:
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'pending', lease_until = NULL, next_publish_at = ?,
                   last_error = ?, updated_at = ?
             WHERE task_id = ? AND status = 'publishing'
            """,
            (now + delay, error[:1000], now, task_id),
        )


def mark_running(task_id: str, value: str) -> tuple[str, str | None]:
    payload, payload_hash = canonical_payload(task_id, value)
    del payload
    now = time.time()
    with transaction() as connection:
        submission = connection.execute(
            "SELECT payload_hash FROM task_submissions WHERE task_id = ?", (task_id,)
        ).fetchone()
        if submission is not None and submission["payload_hash"] != payload_hash:
            return "conflict", None
        existing = connection.execute(
            "SELECT status, result, payload_hash, error FROM task_executions WHERE task_id = ?",
            (task_id,),
        ).fetchone()
        if existing is not None and existing["payload_hash"] not in (None, payload_hash):
            return "conflict", None
        if existing is not None and existing["status"] == "succeeded":
            connection.execute(
                """
                UPDATE task_submissions
                   SET status = 'succeeded', result_json = ?, error_json = NULL,
                       last_error = NULL, lease_until = NULL, updated_at = ?
                 WHERE task_id = ?
                """,
                (existing["result"], now, task_id),
            )
            return "succeeded", existing["result"]
        if existing is not None and existing["status"] == "failed":
            connection.execute(
                """
                UPDATE task_submissions
                   SET status = 'failed', error_json = ?, last_error = ?,
                       lease_until = NULL, updated_at = ?
                 WHERE task_id = ? AND status <> 'succeeded'
                """,
                (existing["error"], existing["error"], now, task_id),
            )
            return "failed", existing["error"]
        connection.execute(
            """
            INSERT INTO task_executions(task_id, status, payload_hash, attempts, updated_at)
            VALUES (?, 'running', ?, 1, CURRENT_TIMESTAMP)
            ON CONFLICT(task_id) DO UPDATE SET
                status = 'running', payload_hash = excluded.payload_hash,
                attempts = task_executions.attempts + 1,
                error = NULL, updated_at = CURRENT_TIMESTAMP
            """,
            (task_id, payload_hash),
        )
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'running', execution_attempts = execution_attempts + 1,
                   updated_at = ? WHERE task_id = ?
            """,
            (now, task_id),
        )
    return "running", None


def mark_retrying(task_id: str, error: str) -> None:
    now = time.time()
    with transaction() as connection:
        connection.execute(
            "UPDATE task_executions SET status = 'retrying', error = ?, updated_at = CURRENT_TIMESTAMP WHERE task_id = ? AND status NOT IN ('succeeded', 'failed')",
            (error[:1000], task_id),
        )
        connection.execute(
            "UPDATE task_submissions SET status = 'retrying', last_error = ?, updated_at = ? WHERE task_id = ? AND status NOT IN ('succeeded', 'failed')",
            (error[:1000], now, task_id),
        )


def mark_failed(task_id: str, kind: str, error: str) -> None:
    now = time.time()
    error_payload = json.dumps({"kind": kind, "message": error[:1000]}, sort_keys=True)
    with transaction() as connection:
        succeeded = connection.execute(
            """
            SELECT 1 FROM task_submissions WHERE task_id = ? AND status = 'succeeded'
            UNION ALL
            SELECT 1 FROM task_executions WHERE task_id = ? AND status = 'succeeded'
            LIMIT 1
            """,
            (task_id, task_id),
        ).fetchone()
        if succeeded is not None:
            return
        connection.execute(
            """
            INSERT INTO task_executions(task_id, status, error, updated_at)
            VALUES (?, 'failed', ?, CURRENT_TIMESTAMP)
            ON CONFLICT(task_id) DO UPDATE SET
                status = 'failed', error = excluded.error, updated_at = CURRENT_TIMESTAMP
            WHERE task_executions.status NOT IN ('succeeded', 'failed')
            """,
            (task_id, error_payload),
        )
        connection.execute(
            """
            UPDATE task_submissions
                   SET status = 'failed', error_json = ?, last_error = ?,
                   lease_until = NULL, updated_at = ?
             WHERE task_id = ? AND status NOT IN ('succeeded', 'failed')
            """,
            (error_payload, error[:1000], now, task_id),
        )


def record_dead_letter(task_id: str, detail: str, body: bytes) -> None:
    now = time.time()
    error_payload = json.dumps(
        {"kind": "delivery_limit", "message": detail[:1000]}, sort_keys=True
    )
    with transaction() as connection:
        connection.execute(
            """
            INSERT OR IGNORE INTO task_failures(task_id, kind, detail, message_body)
            VALUES (?, 'delivery_limit', ?, ?)
            """,
            (task_id, detail[:4000], body),
        )
        succeeded = connection.execute(
            """
            SELECT 1 FROM task_submissions WHERE task_id = ? AND status = 'succeeded'
            UNION ALL
            SELECT 1 FROM task_executions WHERE task_id = ? AND status = 'succeeded'
            LIMIT 1
            """,
            (task_id, task_id),
        ).fetchone()
        if succeeded is not None:
            return
        connection.execute(
            """
            INSERT INTO task_executions(task_id, status, error, updated_at)
            VALUES (?, 'failed', ?, CURRENT_TIMESTAMP)
            ON CONFLICT(task_id) DO UPDATE SET
                status = 'failed', error = excluded.error, updated_at = CURRENT_TIMESTAMP
            WHERE task_executions.status NOT IN ('succeeded', 'failed')
            """,
            (task_id, error_payload),
        )
        connection.execute(
            """
            UPDATE task_submissions
               SET status = 'failed', error_json = ?, last_error = ?,
                   lease_until = NULL, updated_at = ?
             WHERE task_id = ? AND status NOT IN ('succeeded', 'failed')
            """,
            (error_payload, detail[:1000], now, task_id),
        )


def operational_metrics() -> dict[str, Any]:
    initialize_database()
    now = time.time()
    with closing(_connect()) as connection:
        statuses = dict(
            connection.execute(
                "SELECT status, COUNT(*) FROM task_submissions GROUP BY status"
            ).fetchall()
        )
        oldest = connection.execute(
            "SELECT MIN(created_at) FROM task_submissions WHERE status IN ('pending', 'publishing')"
        ).fetchone()[0]
        oldest_by_status = {
            status: max(0, now - float(updated_at))
            for status, updated_at in connection.execute(
                "SELECT status, MIN(updated_at) FROM task_submissions GROUP BY status"
            ).fetchall()
        }
        failure_archive_entries = connection.execute(
            "SELECT COUNT(*) FROM task_failures"
        ).fetchone()[0]
    return {
        "statuses": statuses,
        "oldest_pending_age_seconds": 0 if oldest is None else max(0, now - oldest),
        "oldest_status_age_seconds": oldest_by_status,
        "failure_archive_entries": failure_archive_entries,
    }
