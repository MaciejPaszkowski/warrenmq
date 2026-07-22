import re
import uuid

from flask import Flask, jsonify, request

from database import get_task, initialize_database, submit_task


app = Flask(__name__)
app.config["MAX_CONTENT_LENGTH"] = 262_144
TASK_ID_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}\Z")
MAX_VALUE_CHARACTERS = 20_000


@app.post("/tasks")
def create_task():
    payload = request.get_json(force=True)
    if not isinstance(payload, dict) or "value" not in payload:
        return jsonify({"error": "value is required"}), 400
    if not isinstance(payload["value"], str):
        return jsonify({"error": "value must be a string"}), 400
    if len(payload["value"]) > MAX_VALUE_CHARACTERS:
        return jsonify({"error": "value exceeds 20000 characters"}), 413
    task_id = str(payload.get("task_id") or request.headers.get("Idempotency-Key") or uuid.uuid4())
    if TASK_ID_PATTERN.fullmatch(task_id) is None:
        return jsonify({"error": "task_id must use 1-128 URL-safe identifier characters"}), 400
    value = payload["value"]
    outcome, record = submit_task(task_id, value)
    if outcome == "conflict":
        return jsonify({"error": "task_id already exists with a different payload", "task_id": task_id}), 409
    if outcome == "capacity":
        response = jsonify({"error": "active task capacity reached", "active": record["active"]})
        response.headers["Retry-After"] = "5"
        return response, 429
    response = jsonify({"task_id": task_id, "status": record["status"]})
    response.headers["Location"] = f"/tasks/{task_id}"
    return response, 202


@app.get("/tasks/<task_id>")
def task_status(task_id: str):
    record = get_task(task_id)
    if record is None:
        return jsonify({"error": "task not found"}), 404
    return jsonify(record)


@app.get("/healthz")
def health():
    return {"status": "ok"}


initialize_database()
