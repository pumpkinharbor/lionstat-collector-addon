#!/usr/bin/env bash
# Lionstat Collector add-on entrypoint.
# Reads /data/options.json and exports the env vars ha-collector.py expects.
# Never echoes option values, secrets, or tokens.
set -euo pipefail

OPTIONS_FILE="${OPTIONS_FILE:-/data/options.json}"

log() { echo "[lionstat-collector] $*"; }
fail() { log "ERROR: $*" >&2; exit 1; }

opt() {
  # opt <key> <default>
  local value
  value="$(jq -r --arg k "$1" 'if has($k) and .[$k] != null then (.[$k] | tostring) else "" end' "$OPTIONS_FILE" 2>/dev/null || true)"
  if [[ -z "$value" ]]; then
    printf '%s' "$2"
  else
    printf '%s' "$value"
  fi
}

[[ -r "$OPTIONS_FILE" ]] || fail "$OPTIONS_FILE is missing or unreadable."

INGEST_URL="$(opt ingest_url "https://pumpkinharbor.com/lionstat/api/lionstat/ingest")"
INGEST_SECRET="$(opt ingest_secret "")"
HA_URL="$(opt ha_url "http://supervisor/core")"
HA_TOKEN_OPT="$(opt ha_token "")"
SAMPLE_INTERVAL="$(opt sample_interval_sec 10)"
PUSH_INTERVAL="$(opt push_interval_sec 120)"
MAX_BATCH="$(opt max_batch_samples 120)"
ALLOWLIST="$(opt entity_allowlist "")"
MAX_ROWS="$(opt max_rows 100000)"
MAX_AGE_HOURS="$(opt max_age_hours 72)"
HTTP_TIMEOUT="$(opt http_timeout_sec 15)"
LOG_LEVEL="$(opt log_level info)"

if [[ -z "$INGEST_SECRET" ]]; then
  fail "ingest_secret is not set. Open the add-on's Configuration tab and enter the shared Lionstat ingest secret."
fi
if (( ${#INGEST_SECRET} < 16 )); then
  fail "ingest_secret must be at least 16 characters."
fi

# s6-overlay v3 (HA base images) does not pass the container environment to the
# CMD unless with-contenv is used, so SUPERVISOR_TOKEN can be missing from the
# process env. Fall back to s6's container environment directory.
if [[ -z "${SUPERVISOR_TOKEN:-}" && -r /run/s6/container_environment/SUPERVISOR_TOKEN ]]; then
  SUPERVISOR_TOKEN="$(tr -d '\0\n' < /run/s6/container_environment/SUPERVISOR_TOKEN)"
fi

# Prefer an explicit ha_token option; otherwise use the Supervisor-provided token.
if [[ -n "$HA_TOKEN_OPT" ]]; then
  HA_TOKEN_VALUE="$HA_TOKEN_OPT"
  TOKEN_SOURCE="add-on option ha_token"
elif [[ -n "${SUPERVISOR_TOKEN:-}" ]]; then
  HA_TOKEN_VALUE="$SUPERVISOR_TOKEN"
  TOKEN_SOURCE="Supervisor token"
else
  fail "No Home Assistant token available. Set ha_token in the Configuration tab (Long-Lived Access Token)."
fi

export COLLECTOR_INGEST_URL="$INGEST_URL"
export COLLECTOR_INGEST_SECRET="$INGEST_SECRET"
export COLLECTOR_HA_URL="$HA_URL"
export COLLECTOR_HA_TOKEN="$HA_TOKEN_VALUE"
export COLLECTOR_DB_PATH="${COLLECTOR_DB_PATH:-/data/queue.db}"
export COLLECTOR_SAMPLE_INTERVAL_SEC="$SAMPLE_INTERVAL"
export COLLECTOR_PUSH_INTERVAL_SEC="$PUSH_INTERVAL"
export COLLECTOR_MAX_BATCH_SAMPLES="$MAX_BATCH"
export COLLECTOR_ENTITY_ALLOWLIST="$ALLOWLIST"
export COLLECTOR_MAX_ROWS="$MAX_ROWS"
export COLLECTOR_MAX_AGE_HOURS="$MAX_AGE_HOURS"
export COLLECTOR_HTTP_TIMEOUT_SEC="$HTTP_TIMEOUT"
export COLLECTOR_LOG_LEVEL="$LOG_LEVEL"
export PYTHONUNBUFFERED=1

log "Starting (ha_url=$HA_URL, ingest_url=$INGEST_URL, ha auth=$TOKEN_SOURCE, sample=${SAMPLE_INTERVAL}s, push=${PUSH_INTERVAL}s)"
unset INGEST_SECRET HA_TOKEN_OPT HA_TOKEN_VALUE

exec python3 /app/ha-collector.py
