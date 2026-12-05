#!/usr/bin/env bash
set -euo pipefail

# Скрипт применяет конфигурацию Grafana (datasource + дашборд) через HTTP API.
#
# Ожидаемые файлы по умолчанию:
#   - grafana/dashboards/anchor_tours_pg_live.json (JSON самого dashboard или { "dashboard": ... })
#   - grafana/provisioning/datasources/postgres_dwh.yml (опционально)
#   - grafana/config.json (опционально)

DASHBOARD_FILE="${1:-grafana/dashboards/anchor_tours_pg_live.json}"
GRAFANA_CONFIG_FILE="${GRAFANA_CONFIG_FILE:-grafana/config.json}"
DATASOURCE_YAML="${DATASOURCE_YAML:-grafana/provisioning/datasources/postgres_dwh.yml}"

GRAFANA_URL="${GRAFANA_URL:-http://localhost:3000}"
GRAFANA_USER="${GF_SECURITY_ADMIN_USER:-${GF_ADMIN_USER:-admin}}"
GRAFANA_PASS="${GF_SECURITY_ADMIN_PASSWORD:-${GF_ADMIN_PASSWORD:-admin}}"

DS_UID="${DS_UID:-AnchorToursPostgres}"
DS_NAME="${DS_NAME:-AnchorToursPostgres}"

PG_HOST="${PG_HOST:-postgres}"
PG_PORT="${PG_PORT:-5432}"
PG_DB="${PG_DB:-dwh_practice}"
PG_USER="${PG_USER:-dwh_user}"
PG_PASS="${PG_PASSWORD:-dwh_pass}"

strip_cr() {
  printf '%s' "$1" | tr -d '\r'
}

DASHBOARD_FILE="$(strip_cr "$DASHBOARD_FILE")"
GRAFANA_CONFIG_FILE="$(strip_cr "$GRAFANA_CONFIG_FILE")"
DATASOURCE_YAML="$(strip_cr "$DATASOURCE_YAML")"
GRAFANA_URL="$(strip_cr "$GRAFANA_URL")"
GRAFANA_USER="$(strip_cr "$GRAFANA_USER")"
GRAFANA_PASS="$(strip_cr "$GRAFANA_PASS")"
DS_UID="$(strip_cr "$DS_UID")"
DS_NAME="$(strip_cr "$DS_NAME")"
PG_HOST="$(strip_cr "$PG_HOST")"
PG_PORT="$(strip_cr "$PG_PORT")"
PG_DB="$(strip_cr "$PG_DB")"
PG_USER="$(strip_cr "$PG_USER")"
PG_PASS="$(strip_cr "$PG_PASS")"

if [ ! -f "$DASHBOARD_FILE" ]; then
  echo "Dashboard JSON file not found: $DASHBOARD_FILE" >&2
  exit 1
fi

echo "Waiting for Grafana at $GRAFANA_URL..."
ready=0
for _ in $(seq 1 30); do
  if curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" "${GRAFANA_URL}/api/health" >/dev/null 2>&1; then
    ready=1
    break
  fi
  sleep 2
done

if [ "$ready" -ne 1 ]; then
  echo "Grafana is not reachable at $GRAFANA_URL" >&2
  exit 1
fi

if [ -f "$DATASOURCE_YAML" ]; then
  echo "Found datasource provisioning file: $DATASOURCE_YAML"
fi
if [ -f "$GRAFANA_CONFIG_FILE" ]; then
  echo "Found grafana config file: $GRAFANA_CONFIG_FILE"
fi

DS_BODY=$(cat <<EOF
{
  "name": "${DS_NAME}",
  "uid": "${DS_UID}",
  "type": "postgres",
  "access": "proxy",
  "url": "${PG_HOST}:${PG_PORT}",
  "database": "${PG_DB}",
  "user": "${PG_USER}",
  "secureJsonData": {
    "password": "${PG_PASS}"
  },
  "jsonData": {
    "sslmode": "disable",
    "postgresVersion": 1600,
    "timescaledb": false
  },
  "isDefault": true,
  "editable": true
}
EOF
)

if curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" "${GRAFANA_URL}/api/datasources/uid/${DS_UID}" >/dev/null 2>&1; then
  curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" -X PUT \
    -H "Content-Type: application/json" \
    -d "$DS_BODY" \
    "${GRAFANA_URL}/api/datasources/uid/${DS_UID}" >/dev/null
  echo "Updated datasource '${DS_NAME}' (uid=${DS_UID})."
else
  curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" -X POST \
    -H "Content-Type: application/json" \
    -d "$DS_BODY" \
    "${GRAFANA_URL}/api/datasources" >/dev/null
  echo "Created datasource '${DS_NAME}' (uid=${DS_UID})."
fi

# Ищем настоящий Python (игнорируя заглушку WindowsApps), иначе собираем payload через shell/awk
PY_BIN=""
for candidate in /c/Python*/python.exe /c/ProgramData/Anaconda3/python.exe /c/ProgramData/Miniconda3/python.exe python; do
  if command -v "$candidate" >/dev/null 2>&1; then
    resolved=$(command -v "$candidate")
    resolved="$(strip_cr "$resolved")"
    case "$resolved" in
      *WindowsApps*) continue ;;
    esac
    if "$resolved" -c "import sys; sys.exit(0)" >/dev/null 2>&1; then
      PY_BIN="$resolved"
      break
    fi
  fi
done

if [ -n "$PY_BIN" ]; then
  PAYLOAD=$("$PY_BIN" - "$DASHBOARD_FILE" "$DS_UID" <<'PY'
import json
import sys

dash_path, ds_uid = sys.argv[1], sys.argv[2]
with open(dash_path, "r", encoding="utf-8-sig") as f:
    raw = json.load(f)

if isinstance(raw, dict) and "dashboard" in raw and isinstance(raw["dashboard"], dict):
    dash = raw["dashboard"]
    folder_id = raw.get("folderId", 0)
    overwrite = raw.get("overwrite", True)
else:
    dash = raw
    folder_id = 0
    overwrite = True

if isinstance(dash, dict) and isinstance(dash.get("panels"), list):
    for panel in dash["panels"]:
        if isinstance(panel, dict):
            ds = panel.get("datasource")
            if isinstance(ds, dict) and ds.get("type") == "postgres":
                ds["uid"] = ds_uid

out = {
    "dashboard": dash,
    "folderId": folder_id,
    "overwrite": overwrite,
}
print(json.dumps(out, ensure_ascii=False))
PY
)
else
  CLEAN_JSON=$(tr -d '\r' < "$DASHBOARD_FILE" | sed 's/^\xEF\xBB\xBF//' | awk -v uid="$DS_UID" '{gsub(/"uid"[[:space:]]*:[[:space:]]*"[^"]*"/, "\"uid\": \"" uid "\""); print}')
  if grep -q '"dashboard"[[:space:]]*:' <<< "$CLEAN_JSON"; then
    PAYLOAD="$CLEAN_JSON"
  else
    PAYLOAD=$(printf '{"dashboard":%s,"folderId":0,"overwrite":true}' "$CLEAN_JSON")
  fi
fi

PAYLOAD="$(strip_cr "$PAYLOAD")"

RESPONSE=$(curl -sf -u "${GRAFANA_USER}:${GRAFANA_PASS}" -X POST \
  -H "Content-Type: application/json" \
  -d "$PAYLOAD" \
  "${GRAFANA_URL}/api/dashboards/db")

echo "Imported dashboard successfully: $RESPONSE"
