#!/usr/bin/env bash
# Starts the warrenmq server (builds it if missing), runs the load test,
# then stops the server. Single-shot.
#
# Usage:
#   ./loadtest/run.sh                       # default test (10k messages)
#   ./loadtest/run.sh --count 50000 --producers 4 --consumers 4
#   BROKER_URL=amqp://host:5672/%2F ./loadtest/run.sh --external   # do not start a server

set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
SERVER_BIN="${WARRENMQ_BIN:-/tmp/warrenmq}"
DATA_DIR="${WARRENMQ_DATA:-/tmp/warrenmq-loadtest-data}"
PORT="${WARRENMQ_PORT:-5672}"
MGMT_PORT="${WARRENMQ_MGMT_PORT:-15672}"

EXTERNAL=0
for a in "$@"; do
  case "$a" in
    --external) EXTERNAL=1 ;;
  esac
done

# Separate script flags from benchmark flags
BENCH_ARGS=()
for a in "$@"; do
  case "$a" in
    --external) ;;
    *) BENCH_ARGS+=("$a") ;;
  esac
done

PID=""
cleanup() {
  if [ -n "$PID" ]; then
    echo "[run] stopping warrenmq (pid $PID)..." >&2
    kill "$PID" 2>/dev/null || true
    wait "$PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

if [ "$EXTERNAL" -eq 0 ]; then
  # build the server if the binary is missing
  if [ ! -x "$SERVER_BIN" ]; then
    echo "[run] building warrenmq..." >&2
    (cd "$ROOT" && go build -o "$SERVER_BIN" ./cmd/mqserver)
  fi

  # temporary config
  CFG="$(mktemp -t warrenmq-loadtest.XXXXXX.yaml)"
  cat > "$CFG" <<EOF
server:
  amqp_addr: 0.0.0.0:${PORT}
  heartbeat: 60s
  max_frame_size: 131072
  username: guest
  password: guest
  vhost: /
storage:
  path: ${DATA_DIR}
logging:
  level: warn
  format: text
management:
  addr: 0.0.0.0:${MGMT_PORT}
EOF
  rm -rf "$DATA_DIR"
  echo "[run] starting warrenmq on :${PORT} (data: ${DATA_DIR})" >&2
  "$SERVER_BIN" -config "$CFG" > /tmp/warrenmq-loadtest.log 2>&1 &
  PID=$!

  # wait for healthz
  for _ in $(seq 1 30); do
    if curl -sf "http://localhost:${MGMT_PORT}/healthz" >/dev/null 2>&1; then
      break
    fi
    sleep 0.3
  done

  if ! curl -sf "http://localhost:${MGMT_PORT}/healthz" >/dev/null 2>&1; then
    echo "[run] ERROR: server did not start. Logs:" >&2
    tail -20 /tmp/warrenmq-loadtest.log >&2 || true
    exit 1
  fi
  BROKER_URL="amqp://guest:guest@localhost:${PORT}/%2F"
else
  BROKER_URL="${BROKER_URL:-amqp://guest:guest@localhost:${PORT}/%2F}"
fi

echo "[run] running load test: ${BENCH_ARGS[*]:-(defaults)}" >&2
( cd "$ROOT" && python3 loadtest/bench.py --broker "$BROKER_URL" "${BENCH_ARGS[@]}" )

EXIT=$?
echo "[run] done (exit=$EXIT)" >&2
exit $EXIT
