#!/usr/bin/env bash
set -euo pipefail

INSTALL_DIR="${INSTALL_DIR:-/opt/agy-chain-guard}"
SERVICE_PATH="/etc/systemd/system/agy-chain-guard.service"
WEB2_INSTALL_DIR="${WEB2_INSTALL_DIR:-/opt/web2api-chain-guard}"
WEB2_SERVICE_PATH="/etc/systemd/system/web2api-chain-guard.service"
WITH_WEB2API=0
if [[ "${1:-}" == "--with-web2api" ]]; then
  WITH_WEB2API=1
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_ROOT="$(cd "${SCRIPT_DIR}/.." && pwd)"

if ! command -v node >/dev/null 2>&1; then
  echo "[ERROR] Node.js (>= 18) is required but not found in PATH." >&2
  exit 1
fi

echo "[1/4] Creating ${INSTALL_DIR} and state directory..."
mkdir -p "${INSTALL_DIR}/data"

echo "[2/4] Copying Stravia-dedicated agy-chain-guard v1.4.0 runtime files..."
cp -f "${REPO_ROOT}/agy-chain-guard.mjs" "${INSTALL_DIR}/agy-chain-guard.mjs"
cp -f "${REPO_ROOT}/package.json" "${INSTALL_DIR}/package.json"
cp -f "${REPO_ROOT}/README.md" "${INSTALL_DIR}/README.md"
if [[ ! -f "${INSTALL_DIR}/stravia-guard.json" ]]; then
  cp -f "${REPO_ROOT}/configs/stravia-guard.json" "${INSTALL_DIR}/stravia-guard.json"
fi

echo "[3/4] Installing/updating systemd unit(s)..."
cp -f "${SCRIPT_DIR}/agy-chain-guard.service" "${SERVICE_PATH}"
if [[ "${WITH_WEB2API}" -eq 1 ]]; then
  mkdir -p "${WEB2_INSTALL_DIR}/data"
  cp -f "${REPO_ROOT}/agy-chain-guard.mjs" "${WEB2_INSTALL_DIR}/web2api-chain-guard.mjs"
  cp -f "${REPO_ROOT}/package.json" "${WEB2_INSTALL_DIR}/package.json"
  if [[ ! -f "${WEB2_INSTALL_DIR}/web2api-guard.json" ]]; then
    cp -f "${REPO_ROOT}/configs/web2api-guard.json" "${WEB2_INSTALL_DIR}/web2api-guard.json"
  fi
  cp -f "${SCRIPT_DIR}/web2api-chain-guard.service" "${WEB2_SERVICE_PATH}"
fi
systemctl daemon-reload
systemctl enable agy-chain-guard.service
systemctl restart agy-chain-guard.service

if [[ "${WITH_WEB2API}" -eq 1 ]]; then
  systemctl enable web2api-chain-guard.service
  systemctl restart web2api-chain-guard.service
fi

echo "[4/4] Verifying health endpoint(s)..."
sleep 1
curl -fsS http://127.0.0.1:23472/__guard/health
echo ""
echo "[OK] AgyChainGuard (Stravia) is active on http://127.0.0.1:23472"
if [[ "${WITH_WEB2API}" -eq 1 ]]; then
  curl -fsS http://127.0.0.1:15919/__guard/health
  echo ""
  echo "[OK] Web2API Chain Guard (isolated ${WEB2_INSTALL_DIR}) is active on http://127.0.0.1:15919"
fi