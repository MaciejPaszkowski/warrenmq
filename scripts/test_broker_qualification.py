"""Deterministic broker durability qualification for a single producer and consumer."""

from __future__ import annotations

import argparse
import http.client
import json
import subprocess
import threading
import time
import urllib.error
import urllib.request
import uuid

import pika


def compose(files: list[str], project: str, *arguments: str, check: bool = True):
    command = ["docker", "compose", "-p", project]
    for filename in files:
        command.extend(["-f", filename])
    return subprocess.run(command + list(arguments), check=check)


def connection(port: int = 5672, timeout: float = 60) -> pika.BlockingConnection:
    deadline = time.monotonic() + timeout
    while True:
        try:
            return pika.BlockingConnection(
                pika.ConnectionParameters(
                    "127.0.0.1",
                    port,
                    "/",
                    pika.PlainCredentials("guest", "guest"),
                    socket_timeout=3,
                    blocked_connection_timeout=3,
                )
            )
        except pika.exceptions.AMQPError:
            if time.monotonic() >= deadline:
                raise
            time.sleep(0.25)


def proxy_request(method: str, path: str, payload=None):
    body = None if payload is None else json.dumps(payload).encode()
    request = urllib.request.Request(
        "http://127.0.0.1:8474" + path,
        body,
        {"Content-Type": "application/json"},
        method=method,
    )
    with urllib.request.urlopen(request, timeout=5) as response:
        return json.load(response) if response.length else None


def configure_proxy() -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            proxy_request(
                "POST",
                "/proxies",
                {"name": "amqp", "listen": "0.0.0.0:5672", "upstream": "warrenmq:5672"},
            )
            return
        except urllib.error.HTTPError as error:
            if error.code == 409:
                return
        except (OSError, urllib.error.URLError):
            pass
        time.sleep(0.25)
    raise TimeoutError("Toxiproxy API did not become ready")


def set_proxy_enabled(enabled: bool) -> None:
    proxy_request("POST", "/proxies/amqp", {"enabled": enabled})
    if enabled:
        connection(5673, 30).close()


def checkpoint_path(operation: str, identifier: str, phase: str, suffix: str) -> str:
    return f"/qualification/{operation}.{identifier}.{phase}.{suffix}"


def checkpoint_file(
    files: list[str], project: str, operation: str, identifier: str, phase: str, suffix: str
) -> None:
    filename = checkpoint_path(operation, identifier, phase, suffix)
    compose(files, project, "exec", "-T", "warrenmq", "sh", "-c", f": > {filename}")


def enable_checkpoint(files: list[str], project: str, operation: str, identifier: str, phase: str):
    checkpoint_file(files, project, operation, identifier, phase, "enabled")


def release_checkpoint(files: list[str], project: str, operation: str, identifier: str, phase: str):
    checkpoint_file(files, project, operation, identifier, phase, "release")


def wait_checkpoint(
    files: list[str], project: str, operation: str, identifier: str, phase: str, timeout=30
):
    filename = checkpoint_path(operation, identifier, phase, "reached")
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        result = compose(
            files, project, "exec", "-T", "warrenmq", "test", "-f", filename, check=False
        )
        if result.returncode == 0:
            return
        time.sleep(0.05)
    raise TimeoutError(f"checkpoint {operation}.{identifier}.{phase} was not reached")


def declare_and_purge(queue: str, port: int = 5672) -> None:
    broker = connection(port)
    channel = broker.channel()
    channel.queue_declare(queue=queue, durable=True)
    channel.queue_purge(queue=queue)
    broker.close()


def publish(queue: str, message_id: str, port: int = 5672, body: bytes | None = None) -> bool:
    broker = connection(port)
    channel = broker.channel()
    channel.confirm_delivery()
    try:
        result = channel.basic_publish(
            exchange="",
            routing_key=queue,
            body=body or message_id.encode(),
            properties=pika.BasicProperties(delivery_mode=2, message_id=message_id),
        )
        return result is not False
    finally:
        try:
            broker.close()
        except pika.exceptions.AMQPError:
            pass


def get_message(queue: str, port: int = 5672, acknowledge: bool = True):
    broker = connection(port)
    channel = broker.channel()
    method, properties, body = channel.basic_get(queue, auto_ack=False)
    if method is not None and acknowledge:
        channel.basic_ack(method.delivery_tag)
    try:
        broker.close()
    except pika.exceptions.AMQPError:
        pass
    return method, properties, body


def run_blocking(target):
    result = {"value": None, "error": None}

    def wrapper():
        try:
            result["value"] = target()
        except Exception as error:
            result["error"] = error

    thread = threading.Thread(target=wrapper, daemon=True)
    thread.start()
    return thread, result


def kill_and_restart(files: list[str], project: str) -> None:
    compose(files, project, "kill", "-s", "SIGKILL", "warrenmq")
    compose(files, project, "up", "-d", "warrenmq")
    connection(5672).close()


def sigkill_publish_checkpoint(files: list[str], project: str, phase: str, persisted: bool):
    suffix = uuid.uuid4().hex[:8]
    queue = f"qualification-publish-{phase}-{suffix}"
    message_id = f"publish-{phase}-{suffix}"
    declare_and_purge(queue)
    enable_checkpoint(files, project, "publish", message_id, phase)
    thread, result = run_blocking(lambda: publish(queue, message_id))
    wait_checkpoint(files, project, "publish", message_id, phase)
    kill_and_restart(files, project)
    thread.join(10)
    if thread.is_alive():
        raise TimeoutError("publisher did not observe broker SIGKILL")
    method, properties, _ = get_message(queue)
    observed = method is not None and properties.message_id == message_id
    assert observed == persisted, (phase, persisted, observed, result)
    assert result["value"] is not True, "publisher received a confirm across broker SIGKILL"


def ack_worker(queue: str, ready: threading.Event, start: threading.Event, port: int = 5672):
    broker = connection(port)
    channel = broker.channel()
    method, _, _ = channel.basic_get(queue, auto_ack=False)
    if method is None:
        raise AssertionError("ACK checkpoint message was not delivered")
    ready.set()
    if not start.wait(10):
        raise TimeoutError("ACK checkpoint was not started")
    channel.basic_ack(method.delivery_tag)
    broker.close()


def sigkill_ack_checkpoint(files: list[str], project: str, phase: str, persisted: bool):
    suffix = uuid.uuid4().hex[:8]
    queue = f"qualification-ack-{phase}-{suffix}"
    message_id = f"ack-{phase}-{suffix}"
    declare_and_purge(queue)
    assert publish(queue, message_id)
    enable_checkpoint(files, project, "ack", f"{queue}:1", phase)
    ready, start = threading.Event(), threading.Event()
    thread, result = run_blocking(lambda: ack_worker(queue, ready, start))
    assert ready.wait(10), "message was not delivered for ACK checkpoint"
    start.set()
    wait_checkpoint(files, project, "ack", f"{queue}:1", phase)
    kill_and_restart(files, project)
    release_checkpoint(files, project, "ack", f"{queue}:1", phase)
    thread.join(10)
    if thread.is_alive():
        raise TimeoutError("consumer did not observe broker SIGKILL")
    method, properties, _ = get_message(queue)
    absent = method is None
    assert absent == persisted, (phase, persisted, absent, result, properties)


def toxiproxy_publish_checkpoint(
    files: list[str], project: str, phase: str, persisted: bool | None
):
    suffix = uuid.uuid4().hex[:8]
    queue = f"qualification-toxic-publish-{phase}-{suffix}"
    message_id = f"toxic-publish-{phase}-{suffix}"
    declare_and_purge(queue, 5673)
    enable_checkpoint(files, project, "publish", message_id, phase)
    thread, result = run_blocking(lambda: publish(queue, message_id, 5673))
    wait_checkpoint(files, project, "publish", message_id, phase)
    set_proxy_enabled(False)
    release_checkpoint(files, project, "publish", message_id, phase)
    thread.join(10)
    set_proxy_enabled(True)
    if thread.is_alive():
        raise TimeoutError("publisher did not observe the proxy disconnect")
    observed = False
    deadline = time.monotonic() + (10 if persisted else 2)
    while time.monotonic() < deadline:
        method, properties, _ = get_message(queue, 5673)
        if method is not None:
            observed = properties.message_id == message_id
            break
        time.sleep(0.05)
    if persisted is not None:
        assert observed == persisted, (phase, persisted, observed, result)
    assert result["value"] is not True, "publisher received a confirm across the disconnect"


def toxiproxy_delivery_disconnect():
    suffix = uuid.uuid4().hex[:8]
    queue = f"qualification-toxic-delivery-{suffix}"
    message_id = f"toxic-delivery-{suffix}"
    declare_and_purge(queue, 5673)
    assert publish(queue, message_id, 5673)
    broker = connection(5673)
    channel = broker.channel()
    method, properties, _ = channel.basic_get(queue, auto_ack=False)
    assert method is not None and properties.message_id == message_id
    set_proxy_enabled(False)
    time.sleep(0.5)
    try:
        broker.close()
    except pika.exceptions.AMQPError:
        pass
    set_proxy_enabled(True)
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        method, properties, _ = get_message(queue, 5673)
        if method is not None:
            assert properties.message_id == message_id and method.redelivered
            return
        time.sleep(0.1)
    raise TimeoutError("delivery was not requeued after proxy disconnect")


def toxiproxy_ack_disconnect(files: list[str], project: str):
    suffix = uuid.uuid4().hex[:8]
    queue = f"qualification-toxic-ack-{suffix}"
    message_id = f"toxic-ack-{suffix}"
    declare_and_purge(queue, 5673)
    assert publish(queue, message_id, 5673)
    enable_checkpoint(files, project, "ack", f"{queue}:1", "after_commit")
    ready, start = threading.Event(), threading.Event()
    thread, result = run_blocking(lambda: ack_worker(queue, ready, start, 5673))
    assert ready.wait(10)
    start.set()
    wait_checkpoint(files, project, "ack", f"{queue}:1", "after_commit")
    set_proxy_enabled(False)
    release_checkpoint(files, project, "ack", f"{queue}:1", "after_commit")
    thread.join(10)
    set_proxy_enabled(True)
    assert not thread.is_alive()
    method, _, _ = get_message(queue, 5673)
    assert method is None, result


def readiness_status(port: int) -> int:
    try:
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/readyz", timeout=2) as response:
            return response.status
    except urllib.error.HTTPError as error:
        return error.code
    except (OSError, urllib.error.URLError, http.client.HTTPException):
        return 0


def disk_full(files: list[str], project: str):
    compose(files, project, "--profile", "diskfull", "up", "-d", "--build", "warrenmq-diskfull")
    queue = "qualification-disk-full"
    declare_and_purge(queue, 5682)
    confirmed = set()
    for sequence in range(20):
        message_id = f"disk-confirmed-{sequence}"
        assert publish(queue, message_id, 5682, b"x" * 65536)
        confirmed.add(message_id)
    compose(
        files,
        project,
        "exec",
        "-T",
        "warrenmq-diskfull",
        "touch",
        "/tmp/hold-restart",
    )
    compose(
        files,
        project,
        "exec",
        "-T",
        "warrenmq-diskfull",
        "dd",
        "if=/dev/zero",
        "of=/var/lib/warrenmq/data/pressure.bin",
        "bs=1M",
        "count=64",
        check=False,
    )
    failed = False
    try:
        failed = not publish(queue, "must-not-confirm", 5682, b"y" * 200000)
    except pika.exceptions.AMQPError:
        failed = True
    assert failed, "publisher received a positive confirm while storage was full"
    deadline = time.monotonic() + 20
    while readiness_status(15682) == 200 and time.monotonic() < deadline:
        time.sleep(0.1)
    assert readiness_status(15682) != 200, "broker remained ready after persistent storage failure"
    compose(
        files,
        project,
        "exec",
        "-T",
        "warrenmq-diskfull",
        "rm",
        "-f",
        "/var/lib/warrenmq/data/pressure.bin",
    )
    compose(
        files,
        project,
        "exec",
        "-T",
        "warrenmq-diskfull",
        "rm",
        "-f",
        "/tmp/hold-restart",
    )
    compose(
        files,
        project,
        "exec",
        "-T",
        "warrenmq-diskfull",
        "sh",
        "-c",
        'kill -TERM "$(cat /tmp/broker.pid)" 2>/dev/null || true',
    )
    connection(5682).close()
    received = set()
    while True:
        method, properties, _ = get_message(queue, 5682)
        if method is None:
            break
        received.add(properties.message_id)
    assert confirmed <= received, f"confirmed IDs missing after ENOSPC recovery: {confirmed - received}"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--compose", default="docker/docker-compose.yml")
    parser.add_argument(
        "--qualification-compose", default="docker/docker-compose.qualification.yml"
    )
    parser.add_argument("--project", default="warrenmq-qualification")
    parser.add_argument("--section", choices=("all", "diskfull"), default="all")
    parser.add_argument("--keep", action="store_true")
    args = parser.parse_args()
    files = [args.compose, args.qualification_compose]
    try:
        if args.section == "all":
            compose(files, args.project, "up", "-d", "--build", "warrenmq", "toxiproxy")
            connection().close()
            configure_proxy()
            sigkill_publish_checkpoint(files, args.project, "before_commit", False)
            sigkill_publish_checkpoint(files, args.project, "after_commit", True)
            sigkill_ack_checkpoint(files, args.project, "before_commit", False)
            sigkill_ack_checkpoint(files, args.project, "after_commit", True)
            toxiproxy_publish_checkpoint(files, args.project, "before_commit", None)
            toxiproxy_publish_checkpoint(files, args.project, "after_commit", True)
            toxiproxy_delivery_disconnect()
            toxiproxy_ack_disconnect(files, args.project)
        disk_full(files, args.project)
        print("PASS: deterministic SIGKILL, proxy disconnect, and ENOSPC matrix")
    finally:
        if not args.keep:
            compose(files, args.project, "--profile", "diskfull", "down", "-v")


if __name__ == "__main__":
    main()
