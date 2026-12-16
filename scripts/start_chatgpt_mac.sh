#!/usr/bin/env bash
set -euo pipefail

ROOT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT_DIR"

VENV_DIR="$ROOT_DIR/.venv_chatgpt"
PYTHON_BIN="/opt/homebrew/bin/python3.11"
if [ ! -x "$PYTHON_BIN" ]; then
  PYTHON_BIN="$(command -v python3)"
fi

if [ ! -d "$VENV_DIR" ]; then
  echo "[chatgpt-mac] Creating $VENV_DIR with $PYTHON_BIN..."
  "$PYTHON_BIN" -m venv "$VENV_DIR"
  "$VENV_DIR/bin/pip" install --quiet --upgrade pip
  "$VENV_DIR/bin/pip" install --quiet fastapi uvicorn playwright pillow pydantic
fi

export CHATGPT_HEADLESS=false
export CHATGPT_CHANNEL="${CHATGPT_CHANNEL:-chrome}"
export CHATGPT_PROFILE_DIR="$ROOT_DIR/.chatgpt_session"

echo "[chatgpt-mac] Starting visible Google Chrome ChatGPT worker on http://0.0.0.0:8100 ..."
echo "[chatgpt-mac] Sign in inside the Chrome window that opens, then click 'Test ChatGPT Session' in Setup."
exec "$VENV_DIR/bin/uvicorn" chatgpt_worker.daemon:app --host 0.0.0.0 --port 8100

