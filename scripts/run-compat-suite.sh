#!/usr/bin/env bash
# Unified Multi-Language Official SDK Compatibility Regression Runner for RustMQ.
# Usage:
#   ./scripts/run-compat-suite.sh                # Run all 4 languages (go, java, python, node)
#   ./scripts/run-compat-suite.sh java python    # Run selected language suites
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_PATH="${RUSTMQ_BIN:-$ROOT_DIR/target/release/rustmq}"
TEMPLATE_CFG="$ROOT_DIR/tests/compat/config/rustmq.compat.toml"

if [ "$#" -eq 0 ]; then
  SUITES=(go java python node)
else
  SUITES=("$@")
fi

if [ ! -x "$BIN_PATH" ]; then
  echo "Building release rustmq binary..."
  (cd "$ROOT_DIR" && cargo build --release --bin rustmq)
fi

RUN_DIR="$(mktemp -d "${TMPDIR:-/tmp}/rustmq-compat.XXXXXX")"
DATA_DIR="$RUN_DIR/data"
RUN_CFG="$RUN_DIR/rustmq.toml"
LOG_FILE="$RUN_DIR/rustmq.log"
mkdir -p "$DATA_DIR"
sed "s|__DATA_DIR__|$DATA_DIR|g" "$TEMPLATE_CFG" > "$RUN_CFG"

"$BIN_PATH" check-config --config "$RUN_CFG"

echo "Starting RustMQ single binary ($BIN_PATH)..."
"$BIN_PATH" --config "$RUN_CFG" > "$LOG_FILE" 2>&1 &
SRV_PID=$!

cleanup() {
  if kill -0 "$SRV_PID" 2>/dev/null; then
    kill -TERM "$SRV_PID" 2>/dev/null || true
    wait "$SRV_PID" 2>/dev/null || true
  fi
}
trap cleanup EXIT

for _ in $(seq 1 50); do
  if curl -sf http://127.0.0.1:29090/healthz >/dev/null 2>&1; then
    break
  fi
  sleep 0.2
done

if ! curl -sf http://127.0.0.1:29090/healthz >/dev/null 2>&1; then
  echo "ERROR: RustMQ failed to become healthy. Log output:" >&2
  cat "$LOG_FILE" >&2
  exit 1
fi

echo "=== [0] Verifying Embedded Web Console & Admin CLI ==="
curl -sf http://127.0.0.1:29090/ | grep -q "RustMQ Unified Console"
"$BIN_PATH" admin cluster-status --endpoint 127.0.0.1:29090 >/dev/null

for lang in "${SUITES[@]}"; do
  case "$lang" in
    go)
      echo "=== [Go] Running 7-protocol Official Go SDK Suite ==="
      (cd "$ROOT_DIR/tests/compat/go" && go run .)
      ;;
    java)
      echo "=== [Java] Running Official Java RabbitMQ + RocketMQ 4.x/5.x SDK Suite ==="
      (cd "$ROOT_DIR/tests/compat/java" && mvn -q compile exec:java)
      ;;
    python)
      echo "=== [Python] Running Official Python pika + paho-mqtt v5 SDK Suite ==="
      PY_DIR="$ROOT_DIR/tests/compat/python"
      if [ ! -x "$PY_DIR/.venv/bin/python" ]; then
        python3 -m venv "$PY_DIR/.venv"
        "$PY_DIR/.venv/bin/pip" install -q -r "$PY_DIR/requirements.txt"
      fi
      "$PY_DIR/.venv/bin/python" "$PY_DIR/test_compat.py"
      ;;
    node)
      echo "=== [Node.js] Running Official Node.js amqplib + mqtt.js v5 SDK Suite ==="
      NODE_DIR="$ROOT_DIR/tests/compat/node"
      if [ ! -d "$NODE_DIR/node_modules" ]; then
        (cd "$NODE_DIR" && npm install --no-audit --no-fund --silent)
      fi
      (cd "$NODE_DIR" && node test_compat.mjs)
      ;;
    *)
      echo "Unknown suite: $lang (expected: go | java | python | node)" >&2
      exit 2
      ;;
  esac
done

echo "=== Verifying Prometheus Metrics ==="
curl -sf http://127.0.0.1:29090/metrics | grep -E "^rustmq_(process_rss|disk_usage|rabbitmq_queues|rocketmq_msg|raft_metadata_is_leader)"

echo "=== Verifying Graceful SIGTERM Shutdown ==="
kill -TERM "$SRV_PID"
wait "$SRV_PID"
STATUS=$?
trap - EXIT
if [ "$STATUS" -ne 0 ]; then
  echo "ERROR: RustMQ exited with non-zero status $STATUS" >&2
  cat "$LOG_FILE" >&2
  exit 1
fi
echo "ALL MULTI-LANGUAGE COMPATIBILITY SUITES PASSED! (logs: $LOG_FILE)"
