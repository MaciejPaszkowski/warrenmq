"""Security checks for credentials and the production Compose boundary."""

import argparse
import base64
import json
import os
import subprocess
import urllib.error
import urllib.request

import pika


def check_bad_amqp_credentials(host: str) -> None:
    credentials = pika.PlainCredentials("invalid", "invalid")
    try:
        pika.BlockingConnection(pika.ConnectionParameters(host, 5672, "/", credentials))
    except pika.exceptions.ProbableAuthenticationError:
        return
    raise AssertionError("invalid AMQP credentials were accepted")


def check_management_auth(url: str, username: str, password: str) -> None:
    try:
        urllib.request.urlopen(f"{url}/metrics", timeout=5)
    except urllib.error.HTTPError as error:
        assert error.code == 401, error
    else:
        raise AssertionError("unauthenticated metrics request was accepted")
    token = base64.b64encode(f"{username}:{password}".encode()).decode()
    request = urllib.request.Request(f"{url}/metrics", headers={"Authorization": f"Basic {token}"})
    with urllib.request.urlopen(request, timeout=5) as response:
        assert response.status == 200


def check_compose_boundary(compose_file: str) -> None:
    output = subprocess.check_output(
        ["docker", "compose", "-f", compose_file, "config", "--format", "json"], text=True
    )
    config = json.loads(output)
    broker = config["services"]["warrenmq"]
    assert not broker.get("ports"), "the broker service publishes a host port"
    networks = config.get("networks", {})
    assert any(network.get("internal") for network in networks.values()), "no internal network configured"


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--host", default=os.getenv("WARRENMQ_HOST", "localhost"))
    parser.add_argument("--management-url", default="http://127.0.0.1:15672")
    parser.add_argument("--management-username", default=os.getenv("WARRENMQ_MANAGEMENT_USERNAME", "guest"))
    parser.add_argument("--management-password", default=os.getenv("WARRENMQ_MANAGEMENT_PASSWORD", "guest"))
    parser.add_argument("--compose", default="examples/flask_celery/compose.production.yml")
    args = parser.parse_args()
    check_bad_amqp_credentials(args.host)
    check_management_auth(args.management_url, args.management_username, args.management_password)
    check_compose_boundary(args.compose)
    print("PASS: authentication and production network boundary checks passed")


if __name__ == "__main__":
    main()
