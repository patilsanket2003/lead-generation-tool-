#!/usr/bin/env bash
set -euo pipefail

WORKER_URL="${CHATGPT_WORKER_URL:-http://127.0.0.1:8100}"

if [[ "$WORKER_URL" == *"127.0.0.1"* ]] || [[ "$WORKER_URL" == *"localhost"* ]] || [[ "$WORKER_URL" == *"chatgpt_worker"* ]]; then
  uvicorn chatgpt_worker.daemon:app --host 0.0.0.0 --port 8100 &
  DAEMON_PID=$!

  cleanup() {
    kill -TERM "$DAEMON_PID" 2>/dev/null || true
  }
  trap cleanup EXIT INT TERM

  for _ in $(seq 1 20); do
    if curl -fsS http://127.0.0.1:8100/health >/dev/null 2>&1; then
      break
    fi
    sleep 1
  done
fi

exec celery -A app.celery_app:celery_app worker -Q image_gen -c 1 --loglevel=info
