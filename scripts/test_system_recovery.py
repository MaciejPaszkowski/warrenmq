"""Cold system-bundle restore, topology, restart-order, and corruption qualification."""

from __future__ import annotations

import argparse
import base64
import json
import os
import subprocess
import tempfile
import time
import urllib.error
import urllib.request
import uuid
from pathlib import Path


def compose(compose_file: str, project: str, env: dict[str, str], *arguments: str, check=True):
    return subprocess.run(
        ["docker", "compose", "-p", project, "-f", compose_file, *arguments],
        check=check,
        env=env,
    )


def http_json(url: str, username: str | None = None, password: str | None = None):
    request = urllib.request.Request(url)
    if username is not None:
        token = base64.b64encode(f"{username}:{password}".encode()).decode()
        request.add_header("Authorization", "Basic " + token)
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response)


def wait_http(url: str, timeout=90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(url, timeout=2) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.25)
    raise TimeoutError(f"endpoint did not become ready: {url}")


def submit(base_url: str, task_id: str) -> None:
    body = json.dumps({"task_id": task_id, "value": f"value-{task_id}"}).encode()
    request = urllib.request.Request(
        base_url + "/tasks",
        body,
        {"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        assert response.status == 202


def wait_succeeded(base_url: str, task_id: str, timeout=90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = http_json(base_url + "/tasks/" + task_id)
        if record["status"] == "succeeded":
            return
        if record["status"] == "failed":
            raise AssertionError(record)
        time.sleep(0.25)
    raise TimeoutError(f"task did not succeed: {task_id}")


def sqlite_snapshot(compose_file: str, project: str, env: dict[str, str], running=True):
    script = """
import json, sqlite3
c = sqlite3.connect('/data/state/tasks.db')
statuses = dict(c.execute('SELECT status, COUNT(*) FROM task_submissions GROUP BY status'))
result = {
    'statuses': statuses,
    'submissions': c.execute('SELECT COUNT(*) FROM task_submissions').fetchone()[0],
    'executions': c.execute('SELECT COUNT(*) FROM task_executions').fetchone()[0],
    'effects': c.execute('SELECT COUNT(*) FROM business_effects').fetchone()[0],
    'failures': c.execute('SELECT COUNT(*) FROM task_failures').fetchone()[0],
    'task_statuses': c.execute('SELECT task_id, status, publish_attempts, execution_attempts FROM task_submissions ORDER BY task_id').fetchall(),
    'execution_statuses': c.execute('SELECT task_id, status, attempts FROM task_executions ORDER BY task_id').fetchall(),
    'business_effects': c.execute('SELECT task_id, value FROM business_effects ORDER BY task_id').fetchall(),
    'failure_records': c.execute('SELECT task_id, kind, detail FROM task_failures ORDER BY task_id').fetchall(),
    'missing_effects': c.execute("SELECT COUNT(*) FROM task_submissions s LEFT JOIN business_effects b USING(task_id) WHERE s.status='succeeded' AND b.task_id IS NULL").fetchone()[0],
    'running': c.execute("SELECT COUNT(*) FROM task_submissions WHERE status='running'").fetchone()[0],
}
print(json.dumps(result, sort_keys=True))
c.close()
"""
    action = "exec" if running else "run"
    arguments = [action, "-T"] if running else [action, "--rm", "--no-deps"]
    result = subprocess.check_output(
        [
            "docker", "compose", "-p", project, "-f", compose_file,
            *arguments, "flask", "python", "-c", script,
        ],
        env=env,
        text=True,
    )
    return json.loads(result.strip())


def normalize_topology(base_url: str, username: str, password: str):
    queues = http_json(base_url + "/api/queues", username, password)
    exchanges = http_json(base_url + "/api/exchanges", username, password)
    bindings = http_json(base_url + "/api/bindings", username, password)

    def selected(records, keys):
        normalized = [
            {target: record.get(source) for target, source in keys} for record in records
        ]
        return sorted(normalized, key=lambda value: json.dumps(value, sort_keys=True))

    return {
        "queues": selected(
            queues,
            (
                ("name", "Name"),
                ("durable", "Durable"),
                ("exclusive", "Exclusive"),
                ("auto_delete", "AutoDelete"),
                ("max_length", "MaxLength"),
                ("ready", "Ready"),
                ("in_flight", "InFlight"),
            ),
        ),
        "exchanges": selected(
            exchanges,
            (
                ("name", "Name"),
                ("type", "Type"),
                ("durable", "Durable"),
                ("auto_delete", "AutoDelete"),
                ("internal", "Internal"),
                ("arguments", "Arguments"),
            ),
        ),
        "bindings": selected(
            bindings,
            (
                ("exchange", "Exchange"),
                ("queue", "Queue"),
                ("routing_key", "RoutingKey"),
                ("arguments", "Arguments"),
            ),
        ),
    }


def wait_queue_ready(
    base_url: str, username: str, password: str, queue_name: str, expected: int, timeout=60
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        queues = http_json(base_url + "/api/queues", username, password)
        queue = next((item for item in queues if item.get("Name") == queue_name), None)
        if queue is not None and queue.get("Ready") == expected:
            return
        time.sleep(0.25)
    raise TimeoutError(f"queue {queue_name!r} did not reach ready={expected}")


def stop_for_backup(compose_file: str, project: str, env: dict[str, str]) -> None:
    compose(compose_file, project, env, "stop", "flask", "outbox", "celery")
    compose(compose_file, project, env, "stop", "management-proxy", "toxiproxy")
    compose(compose_file, project, env, "stop", "warrenmq")


def start_after_restore(compose_file: str, project: str, env: dict[str, str]) -> None:
    compose(compose_file, project, env, "up", "-d", "--wait", "warrenmq")
    compose(compose_file, project, env, "run", "--rm", "topology")
    compose(compose_file, project, env, "up", "-d", "outbox", "celery")
    compose(compose_file, project, env, "up", "-d", "flask", "management-proxy")


def verify_restart_orders(
    compose_file: str, project: str, env: dict[str, str], base_url: str
) -> None:
    compose(compose_file, project, env, "stop", "flask", "outbox", "celery", "warrenmq")
    compose(
        compose_file,
        project,
        env,
        "up",
        "-d",
        "--no-deps",
        "flask",
        "outbox",
        "celery",
    )
    wait_http(base_url + "/healthz")
    compose(compose_file, project, env, "up", "-d", "--wait", "warrenmq")
    task_id = "clients-before-broker-" + uuid.uuid4().hex[:8]
    submit(base_url, task_id)
    wait_succeeded(base_url, task_id)

    compose(compose_file, project, env, "stop", "flask", "outbox", "celery", "warrenmq")
    start_after_restore(compose_file, project, env)
    wait_http(base_url + "/healthz")
    task_id = "broker-before-clients-" + uuid.uuid4().hex[:8]
    submit(base_url, task_id)
    wait_succeeded(base_url, task_id)


def corruption_drill(
    compose_file: str,
    project: str,
    env: dict[str, str],
    backup_filename: str,
) -> None:
    corrupt_project = project + "-corrupt"
    compose(compose_file, corrupt_project, env, "run", "--rm", "restore-backup")
    compose(
        compose_file,
        corrupt_project,
        env,
        "run",
        "--rm",
        "--no-deps",
        "--entrypoint",
        "sh",
        "warrenmq",
        "-c",
        "manifest=$(find /var/lib/warrenmq/data -name MANIFEST -type f | head -n 1); test -n \"$manifest\"; truncate -s 1 \"$manifest\"",
    )
    result = compose(
        compose_file,
        corrupt_project,
        env,
        "run",
        "--rm",
        "--no-deps",
        "warrenmq",
        check=False,
    )
    assert result.returncode != 0, "broker accepted a deliberately corrupted BadgerDB copy"
    corrupt_output = "corrupt-repack-" + backup_filename
    corrupt_env = env.copy()
    corrupt_env["BACKUP_FILENAME"] = corrupt_output
    result = compose(
        compose_file,
        corrupt_project,
        corrupt_env,
        "run",
        "--rm",
        "backup",
        check=False,
    )
    assert result.returncode != 0, "bundle backup accepted a corrupted BadgerDB copy"
    compose(compose_file, corrupt_project, env, "down", "-v", check=False)


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--compose", default="examples/flask_celery/compose.production.yml")
    parser.add_argument("--project", default="warrenmq-system-recovery")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--management-url", default="http://127.0.0.1:15672")
    parser.add_argument("--backup-directory")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()

    secret_directory = Path("examples/flask_celery/secrets")
    username = (secret_directory / "management_username.txt").read_text().strip()
    password = (secret_directory / "management_password.txt").read_text().strip()
    backup_directory = args.backup_directory or tempfile.mkdtemp(prefix="warrenmq-recovery-")
    os.chmod(backup_directory, 0o777)
    backup_filename = "qualification-system-backup.tar.gz"
    env = os.environ.copy()
    env.update(
        {
            "BACKUP_DIRECTORY": str(Path(backup_directory).resolve()),
            "BACKUP_FILENAME": backup_filename,
            "BROKER_BUILD_TARGET": "qualification",
            "BROKER_GO_BUILD_TAGS": "qualification",
        }
    )
    restored_project = args.project + "-restored"
    task_ids = ["recovery-" + uuid.uuid4().hex[:8] for _ in range(5)]
    try:
        compose(args.compose, args.project, env, "up", "-d", "--build")
        wait_http(args.base_url + "/healthz")
        for task_id in task_ids:
            submit(args.base_url, task_id)
            wait_succeeded(args.base_url, task_id)
        compose(args.compose, args.project, env, "stop", "celery")
        backlog_task_id = "recovery-backlog-" + uuid.uuid4().hex[:8]
        submit(args.base_url, backlog_task_id)
        wait_queue_ready(args.management_url, username, password, "tasks", 1)
        task_ids.append(backlog_task_id)
        baseline_database = sqlite_snapshot(args.compose, args.project, env)
        baseline_topology = normalize_topology(args.management_url, username, password)
        assert baseline_database["missing_effects"] == 0
        assert baseline_database["running"] == 0
        assert any(
            queue.get("name") == "tasks" and queue.get("ready") == 1
            for queue in baseline_topology["queues"]
        )

        stop_for_backup(args.compose, args.project, env)
        compose(args.compose, args.project, env, "run", "--rm", "backup")
        compose(args.compose, args.project, env, "run", "--rm", "verify-backup")

        compose(args.compose, restored_project, env, "run", "--rm", "restore-backup")
        compose(args.compose, restored_project, env, "up", "-d", "--wait", "warrenmq")
        compose(args.compose, restored_project, env, "up", "-d", "management-proxy")
        wait_http(args.management_url + "/healthz")
        restored_topology = normalize_topology(args.management_url, username, password)
        compose(
            args.compose,
            restored_project,
            env,
            "up",
            "-d",
            "--no-deps",
            "flask",
        )
        wait_http(args.base_url + "/healthz")
        restored_database = sqlite_snapshot(args.compose, restored_project, env)
        assert restored_topology == baseline_topology
        assert restored_database == baseline_database

        start_after_restore(args.compose, restored_project, env)
        wait_http(args.base_url + "/healthz")
        for task_id in task_ids:
            wait_succeeded(args.base_url, task_id)
        verify_restart_orders(args.compose, restored_project, env, args.base_url)
        final_database = sqlite_snapshot(args.compose, restored_project, env)
        assert final_database["missing_effects"] == 0
        assert final_database["running"] == 0
        assert final_database["statuses"].get("running", 0) == 0
        final_topology = normalize_topology(args.management_url, username, password)
        assert all(queue.get("ready", 0) == 0 for queue in final_topology["queues"])
        assert all(queue.get("in_flight", 0) == 0 for queue in final_topology["queues"])
        corruption_drill(args.compose, args.project, env, backup_filename)
        print("PASS: bundle restore, topology, restart orders, effects, and corruption drill")
    finally:
        if not args.keep:
            compose(args.compose, args.project, env, "down", "-v", check=False)
            compose(args.compose, restored_project, env, "down", "-v", check=False)


if __name__ == "__main__":
    main()
