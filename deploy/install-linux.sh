#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR="${INSTALL_DIR:-/opt/agy-chain-guard}"
SERVICE_PATH="/etc/systemd/system/agy-chain-guard.service"
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if ! command -v node >/dev/null 2>&1; then
  echo "[ERROR] Node.js (>= 18) is required but not found in PATH." >&2
  exit 1
fi

echo "[1/4] Creating ${INSTALL_DIR} and state directory..."
mkdir -p "${INSTALL_DIR}/data"

echo "[2/4] Copying agy-chain-guard runtime files..."
cp -f "${REPO_ROOT}/agy-chain-guard.mjs" "${INSTALL_DIR}/agy-chain-guard.mjs"
cp -f "${REPO_ROOT}/package.json" "${INSTALL_DIR}/package.json"
cp -f "${REPO_ROOT}/README.md" "${INSTALL_DIR}/README.md"

echo "[3/4] Installing systemd unit to ${SERVICE_PATH}..."
cp -f "${SCRIPT_DIR}/agy-chain-guard.service" "${SERVICE_PATH}"
systemctl daemon-reload
systemctl enable agy-chain-guard.service
systemctl restart agy-chain-guard.service

echo "[4/4] Verifying health endpoint..."
sleep 1
curl -fsS http://127.0.0.1:23472/__guard/health
echo ""
echo "[OK] AgyChainGuard is active on http://127.0.0.1:23472"
