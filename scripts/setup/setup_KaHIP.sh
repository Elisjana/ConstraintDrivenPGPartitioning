#!/usr/bin/env bash
set -euo pipefail


KAHIP_REPO="https://github.com/KaHIP/KaHIP.git"
PROJECT_ROOT="$(cd "$(dirname "$0")/../.." && pwd)"

TOOLS_BASE="$PROJECT_ROOT/tools"
TOOLS_DIR="$TOOLS_BASE/kahip"
SRC_DIR="$TOOLS_DIR/src"
DEPLOY_DIR="$TOOLS_DIR/deploy"
KAHIP_DIR="$SRC_DIR/KaHIP"

echo "[KaHIP] rootDir      : $PROJECT_ROOT"
echo "[KaHIP] tools base   : $TOOLS_BASE"
echo "[KaHIP] KaHIP source : $KAHIP_DIR"
echo "[KaHIP] deploy dir   : $DEPLOY_DIR"

mkdir -p "$SRC_DIR" "$DEPLOY_DIR"

if command -v apt-get >/dev/null 2>&1; then
  echo "[KaHIP] Installing build dependencies..."
  sudo apt-get update -y
  sudo apt-get install -y \
    git \
    cmake \
    build-essential \
    openmpi-bin \
    libopenmpi-dev
else
  echo "[WARN] apt-get not found. Ensure git, cmake, compiler, MPI exist."
fi

if [[ -d "$KAHIP_DIR/.git" ]]; then
  echo "[KaHIP] Updating existing KaHIP clone..."
  git -C "$KAHIP_DIR" pull --ff-only
else
  echo "[KaHIP] Cloning KaHIP..."
  git clone "$KAHIP_REPO" "$KAHIP_DIR"
fi

cd "$KAHIP_DIR"
echo "[KaHIP] Building KaHIP..."
chmod +x ./compile_withcmake.sh
./compile_withcmake.sh

echo "[KaHIP] Locating binaries..."

KAFFPA_PATH=$(find "$KAHIP_DIR" -type f -name kaffpa | head -n 1 || true)
CHECKER_PATH=$(find "$KAHIP_DIR" -type f \( -name graphchecker -o -name graph_checker \) | head -n 1 || true)

if [[ -z "$KAFFPA_PATH" ]]; then
  echo "[ERROR] kaffpa not found after build."
  exit 1
fi

echo "[KaHIP] Deploying binaries..."

cp -f "$KAFFPA_PATH" "$DEPLOY_DIR/kaffpa"
chmod +x "$DEPLOY_DIR/kaffpa"

if [[ -n "$CHECKER_PATH" ]]; then
  cp -f "$CHECKER_PATH" "$DEPLOY_DIR/graph_checker"
  chmod +x "$DEPLOY_DIR/graph_checker"
else
  echo "[WARN] graph_checker not found (optional)."
fi

echo
echo "[KaHIP] SUCCESS."
echo "Deployed:"
echo "  - $DEPLOY_DIR/kaffpa"
[[ -n "$CHECKER_PATH" ]] && echo "  - $DEPLOY_DIR/graph_checker"
