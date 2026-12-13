#!/usr/bin/env bash
# Unified Multi-Language Official SDK Compatibility Regression Runner for RustMQ.
# Usage:
#   ./scripts/run-compat-suite.sh                        # Run all 7 languages (go, java, python, node, rust, cpp, php)
#   ./scripts/run-compat-suite.sh java python rust php   # Run selected language suites
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
BIN_PATH="${RUSTMQ_BIN:-$ROOT_DIR/target/release/rustmq}"
TEMPLATE_CFG="$ROOT_DIR/tests/compat/config/rustmq.compat.toml"

if [ "$#" -eq 0 ]; then
  SUITES=(go java python node rust cpp php)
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
      echo "=== [Go] Running 60-test Official Go SDK Suite (go test -v) ==="
      (cd "$ROOT_DIR/tests/compat/go" && go test -v -count=1 ./...)
      ;;
    java)
      echo "=== [Java] Running 49-test Official Java JUnit 5 Suite (mvn test) ==="
      (cd "$ROOT_DIR/tests/compat/java" && mvn -q test -Drocketmq.client.localOffsetStoreDir="$RUN_DIR/rmq-java-offsets")
      ;;
    python)
      echo "=== [Python] Running 54-test Official Python pytest Suite (pika + paho-mqtt + stomp.py + rstream + mgmt) ==="
      PY_DIR="$ROOT_DIR/tests/compat/python"
      if [ ! -x "$PY_DIR/.venv/bin/python" ]; then
        python3 -m venv "$PY_DIR/.venv"
      fi
      "$PY_DIR/.venv/bin/pip" install -q -r "$PY_DIR/requirements.txt"
      (cd "$PY_DIR" && "$PY_DIR/.venv/bin/pytest" -v)
      ;;
    node)
      echo "=== [Node.js] Running 49-test Official Node.js Suite (node --test) ==="
      NODE_DIR="$ROOT_DIR/tests/compat/node"
      if [ ! -d "$NODE_DIR/node_modules" ] || [ ! -d "$NODE_DIR/node_modules/rhea" ] || [ ! -d "$NODE_DIR/node_modules/stompit" ] || [ ! -d "$NODE_DIR/node_modules/rabbitmq-stream-js-client" ]; then
        (cd "$NODE_DIR" && npm install --no-audit --no-fund --silent)
      fi
      (cd "$NODE_DIR" && npm test)
      ;;
    rust)
      echo "=== [Rust] Running 41-test Official Rust SDK Suite (cargo test) ==="
      (cd "$ROOT_DIR/tests/compat/rust" && cargo test -- --test-threads=1)
      ;;
    cpp)
      echo "=== [C/C++] Running 41-test Official C/C++ SDK Suite (librabbitmq + Qpid Proton + Paho MQTT C + libcurl + STOMP) ==="
      CPP_DIR="$ROOT_DIR/tests/compat/cpp"
      cmake -S "$CPP_DIR" -B "$CPP_DIR/build" >/dev/null
      cmake --build "$CPP_DIR/build" -j4 >/dev/null
      "$CPP_DIR/build/rustmq_compat_cpp"
      ;;
    php)
      echo "=== [PHP] Running 35-test Official PHP PHPUnit Suite (php-amqplib + php-mqtt + stomp-php + mgmt) ==="
      PHP_DIR="$ROOT_DIR/tests/compat/php"
      if [ ! -d "$PHP_DIR/vendor" ]; then
        (cd "$PHP_DIR" && composer install --no-interaction --quiet)
      fi
      php "$PHP_DIR/test_compat.php"
      ;;
    *)
      echo "Unknown suite: $lang (expected: go | java | python | node | rust | cpp | php)" >&2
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
echo "ALL 7-LANGUAGE (329 TEST CASES) COMPATIBILITY SUITES PASSED! (logs: $LOG_FILE)"
