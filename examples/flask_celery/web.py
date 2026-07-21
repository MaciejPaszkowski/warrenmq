import uuid

from flask import Flask, jsonify, request

from celery_app import celery
from database import initialize_database


app = Flask(__name__)


@app.post("/tasks")
def create_task():
    payload = request.get_json(force=True)
    task_id = payload.get("task_id") or request.headers.get("Idempotency-Key") or str(uuid.uuid4())
    value = str(payload["value"])
    celery.send_task(
        "tasks.apply_business_effect",
        args=[task_id, value],
        task_id=task_id,
        exchange="tasks",
        routing_key="tasks",
        delivery_mode=2,
    )
    response = jsonify({"task_id": task_id, "status": "accepted"})
    response.headers["Location"] = f"/tasks/{task_id}"
    return response, 202


@app.get("/healthz")
def health():
    return {"status": "ok"}


initialize_database()
