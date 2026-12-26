#!/bin/bash
# 可复跑离线自动化：隔离临时 HOME/凭证/录音/端口；全部假供应商 + 本机 loopback；不触碰 8778 与真实缓存。
set -u
cd "$(dirname "$0")/.."
set -e
VENV_PY="${VIDU_OFFLINE_PYTHON:-$(command -v python3 || true)}"
NODE_BIN="${VIDU_OFFLINE_NODE:-$(command -v node || true)}"
if [ ! -x "$VENV_PY" ]; then echo "Python 3.12 required" >&2; exit 2; fi
if [ ! -x "$NODE_BIN" ]; then echo "Node.js required" >&2; exit 2; fi
BASE_TMP="${TMPDIR:-/tmp}"
BASE_TMP="${BASE_TMP%/}"
TMPHOME="$(mktemp -d "$BASE_TMP/vidu-offline-home.XXXXXX")"
cleanup() { rm -rf "$TMPHOME"; }
trap cleanup EXIT
export HOME="$TMPHOME"
export VIDU_OFFLINE_TEST=1
export PYTHONDONTWRITEBYTECODE=1
export CONSOLE_VOICE_DIR="$TMPHOME/voice"
export CONSOLE_TOKEN_FILE="$TMPHOME/console_token"
export CONSOLE_PORT=0
export TMPDIR="$TMPHOME/tmp"
mkdir -p "$TMPDIR"
unset VIDU_MAX_SESSION_SECONDS VIDU_HEARTBEAT_TIMEOUT_SECONDS
"$VENV_PY" -m unittest discover -s offline_tests -p "test_*.py" -v
"$NODE_BIN" offline_tests/console_frontend_test.mjs
