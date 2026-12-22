#!/usr/bin/env bash
set -euo pipefail

# Zero-downtime blue/green deployment script for apiary-server behind Caddy.
# Prerequisites on the host:
#   1. apiary-egressd.service is installed and active (owns Mihomo shards so restarts never drop proxy streams).
#   2. apiary-server@.service template unit is installed in /etc/systemd/system/.
#   3. Caddy imports /etc/caddy/sites.d/apiary.caddy with `reverse_proxy 127.0.0.1:<8080|8081>`.
#
# Usage:
#   deploy-bluegreen.sh /opt/apiary/bin/apiary-server.new [expected-sha256]

NEW_BIN="${1:-/opt/apiary/bin/apiary-server.new}"
EXPECTED_SHA="${2:-}"
BIN_DIR="${APIARY_BIN_DIR:-/opt/apiary/bin}"
BIN_LINK="${BIN_DIR}/apiary-server"
CADDY_SITE="${APIARY_CADDY_SITE:-/etc/caddy/sites.d/apiary.caddy}"
CADDY_MAIN="${APIARY_CADDY_MAIN:-/etc/caddy/Caddyfile}"
READY_TIMEOUT_SEC="${APIARY_READY_TIMEOUT_SEC:-60}"

if [[ ! -f "${NEW_BIN}" ]]; then
  echo "ERROR: candidate binary not found: ${NEW_BIN}" >&2
  exit 1
fi

if [[ -n "${EXPECTED_SHA}" ]]; then
  ACTUAL_SHA="$(sha256sum "${NEW_BIN}" | awk '{print $1}')"
  if [[ "${ACTUAL_SHA}" != "${EXPECTED_SHA}" ]]; then
    echo "ERROR: sha256 mismatch (got ${ACTUAL_SHA}, want ${EXPECTED_SHA})" >&2
    exit 1
  fi
fi

if ! systemctl is-active --quiet apiary-egressd.service; then
  echo "ERROR: apiary-egressd.service must be active before blue/green deploy" >&2
  exit 1
fi

if [[ ! -f "${CADDY_SITE}" ]]; then
  echo "ERROR: Caddy site config not found: ${CADDY_SITE}" >&2
  exit 1
fi

ACTIVE_PORT="$(grep -oE '127\.0\.0\.1:(8080|8081)' "${CADDY_SITE}" | head -n 1 | awk -F: '{print $2}' || true)"
if [[ "${ACTIVE_PORT}" == "8080" ]]; then
  NEXT_PORT="8081"
elif [[ "${ACTIVE_PORT}" == "8081" ]]; then
  NEXT_PORT="8080"
else
  echo "ERROR: could not detect active port (8080/8081) in ${CADDY_SITE}" >&2
  exit 1
fi

echo "==> Active slot: ${ACTIVE_PORT}, target slot: ${NEXT_PORT}"

# Versioned binary install + atomic symlink switch so the running old binary stays untouched.
TS="$(date -u +%Y%m%d-%H%M%S)"
RELEASE_BIN="${BIN_DIR}/apiary-server.release-${TS}"
PREV_TARGET=""
if [[ -L "${BIN_LINK}" ]]; then
  PREV_TARGET="$(readlink -f "${BIN_LINK}")"
elif [[ -f "${BIN_LINK}" ]]; then
  PREV_TARGET="${BIN_DIR}/apiary-server.pre-bluegreen-${TS}"
  cp -a "${BIN_LINK}" "${PREV_TARGET}"
fi

install -m 0755 "${NEW_BIN}" "${RELEASE_BIN}"
rm -f "${NEW_BIN}"
ln -sfn "${RELEASE_BIN}" "${BIN_LINK}"

rollback_bin() {
  echo "==> Rolling back ${BIN_LINK} and stopping apiary-server@${NEXT_PORT}" >&2
  systemctl stop "apiary-server@${NEXT_PORT}" >/dev/null 2>&1 || true
  if [[ -n "${PREV_TARGET}" && -f "${PREV_TARGET}" ]]; then
    ln -sfn "${PREV_TARGET}" "${BIN_LINK}"
  fi
}

echo "==> Starting apiary-server@${NEXT_PORT}"
if ! systemctl restart "apiary-server@${NEXT_PORT}"; then
  rollback_bin
  exit 1
fi

echo "==> Waiting for http://127.0.0.1:${NEXT_PORT}/readyz (timeout=${READY_TIMEOUT_SEC}s)"
READY=0
for ((i = 1; i <= READY_TIMEOUT_SEC; i++)); do
  CODE="$(curl -sS -o /dev/null -w '%{http_code}' "http://127.0.0.1:${NEXT_PORT}/readyz" 2>/dev/null || true)"
  if [[ "${CODE}" == "200" ]]; then
    READY=1
    break
  fi
  if ! systemctl is-active --quiet "apiary-server@${NEXT_PORT}"; then
    echo "ERROR: apiary-server@${NEXT_PORT} exited prematurely" >&2
    journalctl -u "apiary-server@${NEXT_PORT}" -n 30 --no-pager >&2 || true
    rollback_bin
    exit 1
  fi
  sleep 1
done

if [[ "${READY}" != "1" ]]; then
  echo "ERROR: apiary-server@${NEXT_PORT} did not become ready within ${READY_TIMEOUT_SEC}s" >&2
  journalctl -u "apiary-server@${NEXT_PORT}" -n 30 --no-pager >&2 || true
  rollback_bin
  exit 1
fi

echo "==> Switching Caddy upstream ${ACTIVE_PORT} -> ${NEXT_PORT}"
TMP_CADDY="$(mktemp)"
sed -E "s/127\.0\.0\.1:${ACTIVE_PORT}\b/127.0.0.1:${NEXT_PORT}/g" "${CADDY_SITE}" > "${TMP_CADDY}"
chmod 0644 "${TMP_CADDY}"
BACKUP_CADDY="${CADDY_SITE}.bak-${TS}"
cp -a "${CADDY_SITE}" "${BACKUP_CADDY}"
mv -f "${TMP_CADDY}" "${CADDY_SITE}"

if ! caddy validate --config "${CADDY_MAIN}" >/dev/null 2>&1 || ! systemctl reload caddy; then
  echo "ERROR: Caddy validation/reload failed, restoring ${CADDY_SITE}" >&2
  mv -f "${BACKUP_CADDY}" "${CADDY_SITE}"
  systemctl reload caddy || true
  rollback_bin
  exit 1
fi
rm -f "${BACKUP_CADDY}"

systemctl enable "apiary-server@${NEXT_PORT}" >/dev/null 2>&1 || true
systemctl disable "apiary-server@${ACTIVE_PORT}" >/dev/null 2>&1 || true

# Gracefully drain the old slot (in-flight SSE streams finish within APIARY_SHUTDOWN_TIMEOUT).
if systemctl is-active --quiet "apiary-server@${ACTIVE_PORT}"; then
  echo "==> Draining old slot apiary-server@${ACTIVE_PORT}..."
  systemctl stop "apiary-server@${ACTIVE_PORT}"
fi
# Stop legacy non-templated unit if this is the first cutover from apiary-server.service.
if systemctl is-active --quiet apiary-server.service; then
  echo "==> Draining legacy apiary-server.service..."
  systemctl disable --now apiary-server.service >/dev/null 2>&1 || true
fi

# Retain last 5 versioned release binaries for quick rollback.
ls -1t "${BIN_DIR}"/apiary-server.release-* 2>/dev/null | tail -n +6 | xargs -r rm -f

echo "==> Blue/green deploy succeeded!"
echo "    Active slot: apiary-server@${NEXT_PORT} (release: ${RELEASE_BIN})"
if [[ -n "${PREV_TARGET}" ]]; then
  echo "    Previous binary preserved for rollback: ${PREV_TARGET}"
fi
