#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ENGINE_DIR="$ROOT_DIR/qyflow-engine"
STUDIO_DIR="$ROOT_DIR/qyflow-studio"
JAR_PATH="$ENGINE_DIR/target/qyflow-engine.jar"
ENGINE_PORT="${QYFLOW_ENGINE_PORT:-8080}"
STUDIO_PORT="${QYFLOW_STUDIO_PORT:-5173}"
LOG_DIR="$ROOT_DIR/.demo-logs"
mkdir -p "$LOG_DIR"

if [[ ! -f "$JAR_PATH" ]]; then
  echo "[1/3] Building qyflow-engine.jar ..."
  mvn -f "$ENGINE_DIR/pom.xml" -B package -DskipTests
fi

if [[ ! -d "$STUDIO_DIR/node_modules" ]]; then
  echo "[2/3] Installing qyflow-studio dependencies ..."
  npm --prefix "$STUDIO_DIR" ci
fi

cleanup() {
  echo ""
  echo "Stopping QYFlow demo services ..."
  [[ -n "${STUDIO_PID:-}" ]] && kill "$STUDIO_PID" 2>/dev/null || true
  [[ -n "${ENGINE_PID:-}" ]] && kill "$ENGINE_PID" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

echo "[3/3] Starting QYFlow Engine (port $ENGINE_PORT) and Studio (port $STUDIO_PORT) ..."
java -jar "$JAR_PATH" --spring.profiles.active=h2 --server.port="$ENGINE_PORT" \
  >"$LOG_DIR/engine.out.log" 2>"$LOG_DIR/engine.err.log" &
ENGINE_PID=$!

for _ in $(seq 1 60); do
  if curl -fsS "http://127.0.0.1:$ENGINE_PORT/actuator/health" | grep -q '"UP"'; then
    break
  fi
  sleep 0.5
done

QYFLOW_ENGINE_TARGET="http://127.0.0.1:$ENGINE_PORT" \
  npm --prefix "$STUDIO_DIR" run dev -- --host 127.0.0.1 --port "$STUDIO_PORT" &
STUDIO_PID=$!

echo ""
echo "======================================================="
echo "  QYFlow Local Demo is running!"
echo "  Studio : http://127.0.0.1:$STUDIO_PORT/"
echo "  Engine : http://127.0.0.1:$ENGINE_PORT"
echo "  Press Ctrl+C to stop both services."
echo "======================================================="

wait
