#!/usr/bin/env bash
# =============================================================================
# Idempotent Debezium PostgreSQL Connector Registration Script
# =============================================================================
# Waits for Debezium Connect REST API, creates or updates the connector from
# infra/debezium/fintech-pg-connector.json, and waits until both the connector
# and task 0 report RUNNING.
# =============================================================================
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEBEZIUM_URL="${DEBEZIUM_URL:-http://localhost:8083}"
DEBEZIUM_URL="${DEBEZIUM_URL%/}"
CONNECTOR_FILE="${CONNECTOR_FILE:-${SCRIPT_DIR}/fintech-pg-connector.json}"
TIMEOUT_SECONDS="${TIMEOUT_SECONDS:-120}"

if [[ ! -f "${CONNECTOR_FILE}" ]]; then
  echo "ERROR: Connector config file not found: ${CONNECTOR_FILE}" >&2
  exit 1
fi

CONNECTOR_NAME="$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["name"])' "${CONNECTOR_FILE}")"
CONNECTOR_CONFIG_JSON="$(python3 -c 'import json, sys; print(json.dumps(json.load(open(sys.argv[1]))["config"]))' "${CONNECTOR_FILE}")"

echo "Waiting for Debezium Connect API at ${DEBEZIUM_URL}/connectors (timeout=${TIMEOUT_SECONDS}s)..."
deadline=$((SECONDS + TIMEOUT_SECONDS))
until curl -sf "${DEBEZIUM_URL}/connectors" >/dev/null 2>&1; do
  if (( SECONDS >= deadline )); then
    echo "ERROR: Timed out waiting for Debezium Connect at ${DEBEZIUM_URL}" >&2
    exit 1
  fi
  sleep 2
done
echo "Debezium Connect API is ready."

http_code="$(curl -s -o /tmp/dbz_check_body.json -w '%{http_code}' "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}")"
if [[ "${http_code}" == "200" ]]; then
  echo "Connector '${CONNECTOR_NAME}' already exists — updating config idempotently..."
  resp_code="$(curl -s -o /tmp/dbz_resp_body.json -w '%{http_code}' \
    -X PUT \
    -H "Content-Type: application/json" \
    --data "${CONNECTOR_CONFIG_JSON}" \
    "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}/config")"
  if [[ "${resp_code}" != "200" && "${resp_code}" != "201" ]]; then
    echo "ERROR: Failed to update connector '${CONNECTOR_NAME}' (HTTP ${resp_code}):" >&2
    cat /tmp/dbz_resp_body.json >&2 || true
    exit 1
  fi
elif [[ "${http_code}" == "404" ]]; then
  echo "Creating connector '${CONNECTOR_NAME}' from ${CONNECTOR_FILE}..."
  resp_code="$(curl -s -o /tmp/dbz_resp_body.json -w '%{http_code}' \
    -X POST \
    -H "Content-Type: application/json" \
    --data @"${CONNECTOR_FILE}" \
    "${DEBEZIUM_URL}/connectors")"
  if [[ "${resp_code}" != "200" && "${resp_code}" != "201" && "${resp_code}" != "409" ]]; then
    echo "ERROR: Failed to create connector '${CONNECTOR_NAME}' (HTTP ${resp_code}):" >&2
    cat /tmp/dbz_resp_body.json >&2 || true
    exit 1
  fi
else
  echo "ERROR: Unexpected HTTP ${http_code} checking connector '${CONNECTOR_NAME}':" >&2
  cat /tmp/dbz_check_body.json >&2 || true
  exit 1
fi

rm -f /tmp/dbz_check_body.json /tmp/dbz_resp_body.json

echo "Waiting for connector '${CONNECTOR_NAME}' and task 0 to reach RUNNING..."
deadline=$((SECONDS + TIMEOUT_SECONDS))
while true; do
  status_json="$(curl -sf "${DEBEZIUM_URL}/connectors/${CONNECTOR_NAME}/status" || true)"
  if [[ -n "${status_json}" ]]; then
    state="$(python3 - "${status_json}" <<'PY'
import json, sys
s = json.loads(sys.argv[1])
conn_state = s.get("connector", {}).get("state", "UNKNOWN")
tasks = s.get("tasks", [])
task0_state = tasks[0].get("state", "MISSING") if tasks else "MISSING"
if conn_state == "FAILED" or task0_state == "FAILED":
    print(f"FAILED::{conn_state}::{task0_state}")
elif conn_state == "RUNNING" and task0_state == "RUNNING":
    print("RUNNING")
else:
    print(f"WAIT::{conn_state}::{task0_state}")
PY
)"
    if [[ "${state}" == "RUNNING" ]]; then
      echo "Connector '${CONNECTOR_NAME}' and task 0 are RUNNING!"
      echo "${status_json}"
      exit 0
    fi
    if [[ "${state}" == FAILED::* ]]; then
      echo "ERROR: Connector '${CONNECTOR_NAME}' entered FAILED state (${state}):" >&2
      echo "${status_json}" >&2
      exit 1
    fi
  fi

  if (( SECONDS >= deadline )); then
    echo "ERROR: Timed out waiting for connector '${CONNECTOR_NAME}' and task 0 to reach RUNNING." >&2
    echo "Last status: ${status_json}" >&2
    exit 1
  fi
  sleep 2
done
