"""Deterministic worker-loss tests for the production Flask/Celery pattern."""

import argparse
import json
import os
import subprocess
import time
import urllib.error
import urllib.request


def compose(arguments, *, env):
    subprocess.run(
        ["docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"], "-f", env["COMPOSE_FILE"], *arguments],
        check=True,
        env=env,
    )


def submit(base_url: str, task_id: str) -> None:
    body = json.dumps({"task_id": task_id, "value": f"value-{task_id}"}).encode()
    request = urllib.request.Request(
        f"{base_url}/tasks", body, {"Content-Type": "application/json"}, method="POST"
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        assert response.status == 202, response.status


def status(base_url: str, task_id: str) -> dict:
    with urllib.request.urlopen(f"{base_url}/tasks/{task_id}", timeout=5) as response:
        return json.load(response)


def wait_for_http(base_url: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(f"{base_url}/healthz", timeout=2) as response:
                if response.status == 200:
                    return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.2)
    raise TimeoutError("Flask health endpoint did not become ready")


def configure_toxiproxy() -> None:
    body = json.dumps(
        {"name": "amqp", "listen": "0.0.0.0:5672", "upstream": "warrenmq:5672"}
    ).encode()
    request = urllib.request.Request(
        "http://127.0.0.1:8474/proxies",
        body,
        {"Content-Type": "application/json"},
        method="POST",
    )
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            with urllib.request.urlopen(request, timeout=2) as response:
                if response.status in (200, 201):
                    return
        except urllib.error.HTTPError as error:
            if error.code == 409:
                return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.2)
    raise TimeoutError("Toxiproxy API did not become ready")


def wait_for_checkpoint(env, task_id: str, phase: str, timeout: float = 60) -> None:
    marker = f"{env['QUALIFICATION_CHECKPOINT_DIR']}/{task_id}.{phase}.reached"
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = subprocess.run(
            [
                "docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"],
                "-f", env["COMPOSE_FILE"], "exec", "-T", "flask", "python", "-c",
                f"from pathlib import Path; raise SystemExit(0 if Path({marker!r}).exists() else 1)",
            ],
            env=env,
        )
        if result.returncode == 0:
            return
        time.sleep(0.1)
    raise TimeoutError(f"checkpoint {phase!r} was not reached")


def release_checkpoint(env, task_id: str, phase: str) -> None:
    release = f"{env['QUALIFICATION_CHECKPOINT_DIR']}/{task_id}.{phase}.release"
    compose(
        [
            "exec", "-T", "-u", "0", "flask", "python", "-c",
            f"from pathlib import Path; Path({release!r}).write_text('release\\n', encoding='utf-8')",
        ],
        env=env,
    )


def enable_checkpoint(env, task_id: str, phase: str) -> None:
    enabled = f"{env['QUALIFICATION_CHECKPOINT_DIR']}/{task_id}.{phase}.enabled"
    compose(
        [
            "exec", "-T", "-u", "0", "flask", "python", "-c",
            f"import os; from pathlib import Path; p=Path({enabled!r}); p.parent.mkdir(parents=True, exist_ok=True); os.chmod(p.parent, 0o777); p.write_text('enabled\\n', encoding='utf-8')",
        ],
        env=env,
    )


def wait_for_success(base_url: str, task_id: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = status(base_url, task_id)
        if record["status"] == "succeeded":
            return
        if record["status"] == "failed":
            raise AssertionError(f"task failed: {record}")
        time.sleep(0.2)
    raise TimeoutError(f"task {task_id!r} did not succeed")


def wait_for_failure(base_url: str, task_id: str, timeout: float = 90) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        record = status(base_url, task_id)
        if record["status"] == "failed":
            return
        if record["status"] == "succeeded":
            raise AssertionError(f"task unexpectedly succeeded: {record}")
        time.sleep(0.2)
    raise TimeoutError(f"task {task_id!r} did not reach final failure")


def effect_count(env, task_id: str) -> int:
    command = (
        "import sqlite3; c=sqlite3.connect('/data/state/tasks.db'); "
        f"print(c.execute(\"SELECT COUNT(*) FROM business_effects WHERE task_id=?\", ({task_id!r},)).fetchone()[0]); "
        "c.close()"
    )
    result = subprocess.check_output(
        [
            "docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"],
            "-f", env["COMPOSE_FILE"], "exec", "-T", "flask", "python", "-c", command,
        ],
        env=env,
        text=True,
    )
    return int(result.strip())


def database_value(env, query: str, parameters: tuple = ()) -> str:
    command = (
        "import sqlite3; c=sqlite3.connect('/data/state/tasks.db'); "
        f"print(c.execute({query!r}, {parameters!r}).fetchone()[0]); c.close()"
    )
    result = subprocess.check_output(
        [
            "docker", "compose", "-p", env["COMPOSE_PROJECT_NAME"],
            "-f", env["COMPOSE_FILE"], "exec", "-T", "flask", "python", "-c", command,
        ],
        env=env,
        text=True,
    )
    return result.strip()


def database_scalar(env, query: str, parameters: tuple = ()) -> int:
    return int(database_value(env, query, parameters))


def wait_database_scalar(env, query: str, parameters: tuple, expected: int, timeout=30) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if database_scalar(env, query, parameters) == expected:
            return
        time.sleep(0.2)
    raise TimeoutError(f"database query did not reach {expected}: {query}")


def run_scenario(env, base_url: str, task_id: str, phase: str) -> None:
    enable_checkpoint(env, task_id, phase)
    submit(base_url, task_id)
    wait_for_checkpoint(env, task_id, phase)
    compose(["kill", "-s", "SIGKILL", "celery"], env=env)
    release_checkpoint(env, task_id, phase)
    compose(["up", "-d", "celery"], env=env)
    wait_for_success(base_url, task_id)
    assert effect_count(env, task_id) == 1, f"duplicate effect for {task_id}"


def run_failure_paths(env, base_url: str) -> None:
    permanent = "qualification-exception-direct-dlq"
    submit(base_url, permanent)
    wait_for_failure(base_url, permanent)
    wait_database_scalar(
        env, "SELECT COUNT(*) FROM task_failures WHERE task_id = ?", (permanent,), 1
    )
    assert "x-death" in database_value(
        env, "SELECT detail FROM task_failures WHERE task_id = ?", (permanent,)
    )

    retryable = "qualification-retryable-celery"
    submit(base_url, retryable)
    wait_for_success(base_url, retryable)
    assert database_scalar(
        env, "SELECT attempts FROM task_executions WHERE task_id = ?", (retryable,)
    ) >= 3
    assert database_scalar(
        env, "SELECT COUNT(*) FROM task_failures WHERE task_id = ?", (retryable,)
    ) == 0

    hard_timeout = "qualification-hard-timeout-redelivery"
    submit(base_url, hard_timeout)
    wait_for_failure(base_url, hard_timeout)
    wait_database_scalar(
        env, "SELECT COUNT(*) FROM task_failures WHERE task_id = ?", (hard_timeout,), 1
    )
    assert "x-death" in database_value(
        env, "SELECT detail FROM task_failures WHERE task_id = ?", (hard_timeout,)
    )
    assert database_scalar(
        env, "SELECT attempts FROM task_executions WHERE task_id = ?", (hard_timeout,)
    ) >= 5
    assert database_scalar(
        env, "SELECT COUNT(*) FROM task_executions WHERE task_id = ? AND status = 'running'",
        (hard_timeout,),
    ) == 0


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--compose", default="examples/flask_celery/compose.production.yml")
    parser.add_argument("--project", default="warrenmq-app-faults")
    parser.add_argument("--base-url", default="http://127.0.0.1:8000")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    env = os.environ.copy()
    env["COMPOSE_FILE"] = args.compose
    env["COMPOSE_PROJECT_NAME"] = args.project
    env["CELERY_BUILD_TARGET"] = "qualification"
    env["BROKER_BUILD_TARGET"] = "qualification"
    env["BROKER_GO_BUILD_TAGS"] = "qualification"
    env["BROKER_QUALIFICATION_CHECKPOINT_DIR"] = "/qualification/broker"
    env["WARRENMQ_QUALIFICATION"] = "1"
    env["OUTBOX_TASK_NAME"] = "tasks.qualification_fault"
    env["QUALIFICATION_CHECKPOINT_DIR"] = "/qualification/application"
    env["BROKER_HOST"] = "toxiproxy"
    env["COMPOSE_PROFILES"] = "qualification"
    try:
        compose(
            [
                "up", "-d", "--build",
                "warrenmq", "toxiproxy", "flask", "management-proxy",
            ],
            env=env,
        )
        configure_toxiproxy()
        compose(["up", "-d", "--build", "topology"], env=env)
        compose(["up", "-d", "--build", "outbox", "celery"], env=env)
        wait_for_http(args.base_url)
        run_failure_paths(env, args.base_url)
        run_scenario(env, args.base_url, "fault-in-transaction", "in_transaction")
        run_scenario(env, args.base_url, "fault-after-commit", "after_commit")
        print(
            "PASS: exception, retry, hard timeout, in-transaction loss, and post-commit loss "
            "all reached deterministic final states"
        )
    finally:
        if not args.keep:
            compose(["down", "-v"], env=env)


if __name__ == "__main__":
    main()
