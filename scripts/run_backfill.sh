#!/usr/bin/env bash
set -euo pipefail

# По умолчанию 10 дат: с 2026-11-25 по 2026-12-04 включительно.
# Примеры:
#   ./scripts/run_backfill.sh
#   DAYS_COUNT=10 END_DATE=2026-12-04 ./scripts/run_backfill.sh
#   ./scripts/run_backfill.sh 2026-12-01 2026-12-02

SERVICE_NAME="${SERVICE_NAME:-airflow-webserver}"
DAGS=("dag_anchor_tours" "dag_marketplace_marts" "dag_mongo_logs")
REFRESH_MART_DAG="${REFRESH_MART_DAG:-dag_refresh_pg_mart}"

DAYS_COUNT="${DAYS_COUNT:-10}"
END_DATE="${END_DATE:-2026-12-04}"

MAX_ACTIVE_RUNS="${MAX_ACTIVE_RUNS:-2}"
POLL_INTERVAL="${POLL_INTERVAL:-5}"
SLEEP_BETWEEN_TRIGGERS="${SLEEP_BETWEEN_TRIGGERS:-1}"
WAIT_FOR_COMPLETION="${WAIT_FOR_COMPLETION:-0}"
POST_WAIT_SEC="${POST_WAIT_SEC:-10}"
COMPOSE_PROJECT="${COMPOSE_PROJECT:-}"

compose_cmd() {
  if [ -n "${COMPOSE_PROJECT}" ]; then
    docker compose -p "${COMPOSE_PROJECT}" "$@"
  else
    docker compose "$@"
  fi
}

cleanup() {
  echo ""
  echo "[WARN] Получен сигнал остановки. Новые DAG не запускаются, выход..."
  exit 130
}
trap cleanup INT TERM

# Берём доступный бинарник Python внутри контейнера Airflow
PY_BIN="${PY_BIN:-python3}"

active_runs_count() {
  local dag_id="$1"
  compose_cmd exec -T "${SERVICE_NAME}" "${PY_BIN}" -c '
import sys
from airflow.models.dagrun import DagRun
from airflow.utils.db import create_session
from airflow.utils.state import DagRunState

dag_id = sys.argv[1]
states = [DagRunState.QUEUED, DagRunState.RUNNING]
with create_session() as session:
    cnt = (
        session.query(DagRun)
        .filter(DagRun.dag_id == dag_id, DagRun.state.in_(states))
        .count()
    )
print(cnt)
' "${dag_id}" 2>/dev/null | tr -d '[:space:]'
}

wait_for_slot() {
  local dag_id="$1"
  while true; do
    local active
    active="$(active_runs_count "${dag_id}")"
    if [[ "${active}" =~ ^[0-9]+$ ]] && [ "${active}" -lt "${MAX_ACTIVE_RUNS}" ]; then
      break
    fi
    echo "[THROTTLE] ${dag_id}: активных/в очереди runs = ${active:-?} (лимит ${MAX_ACTIVE_RUNS}), ждём ${POLL_INTERVAL}s..."
    sleep "${POLL_INTERVAL}"
  done
}

wait_for_all_dags() {
  echo "[WAIT] Ожидание завершения всех активных runs..."
  while true; do
    local total_active=0
    for dag_id in "${DAGS[@]}"; do
      local cnt
      cnt="$(active_runs_count "${dag_id}")"
      if [[ "${cnt}" =~ ^[0-9]+$ ]]; then
        total_active=$((total_active + cnt))
      fi
    done
    if [ "${total_active}" -eq 0 ]; then
      echo "[WAIT] Все runs завершены."
      break
    fi
    echo "[WAIT] Осталось активных/в очереди runs: ${total_active}, ждём ${POLL_INTERVAL}s..."
    sleep "${POLL_INTERVAL}"
  done
}

trigger_dag_for_date() {
  local dag_id="$1"
  local load_date="$2"
  local payload
  payload=$(printf '{"loaddate": "%s"}' "${load_date}")

  compose_cmd exec -T "${SERVICE_NAME}" airflow dags trigger \
    --conf "${payload}" \
    "${dag_id}" >/dev/null
}

# Генерация дат на стороне Bash (без вызова python на хосте Windows)
stream_dates() {
  if [ "$#" -gt 0 ]; then
    printf '%s\n' "$@"
    return 0
  fi

  if ! [[ "${DAYS_COUNT}" =~ ^[0-9]+$ ]] || [ "${DAYS_COUNT}" -le 0 ]; then
    return 1
  fi

  local offset=$((DAYS_COUNT - 1))
  local start_d
  start_d="$(date -d "${END_DATE} -${offset} days" +%F)"

  local i=0
  while [ "${i}" -lt "${DAYS_COUNT}" ]; do
    date -d "${start_d} +${i} days" +%F
    i=$((i + 1))
  done
}

LAST_DATE=""
COUNT=0

while IFS= read -r d; do
  d="${d%$'\r'}"
  [ -z "${d}" ] && continue
  LAST_DATE="${d}"
  COUNT=$((COUNT + 1))
  echo "=== [${COUNT}/${DAYS_COUNT}] loaddate=${d} ==="

  for dag_id in "${DAGS[@]}"; do
    wait_for_slot "${dag_id}"
    echo "  -> Triggering ${dag_id} (${d})"
    trigger_dag_for_date "${dag_id}" "${d}"
    sleep "${SLEEP_BETWEEN_TRIGGERS}"
  done
done < <(stream_dates "$@")

if [ "${COUNT}" -eq 0 ]; then
  echo "[WARN] Нет дат для обработки. Проверьте END_DATE=${END_DATE} и DAYS_COUNT=${DAYS_COUNT}."
  exit 1
fi

if [ "${WAIT_FOR_COMPLETION}" = "1" ]; then
  wait_for_all_dags
fi

if [ -n "${REFRESH_MART_DAG}" ] && [ -n "${LAST_DATE}" ]; then
  echo "=== Triggering ${REFRESH_MART_DAG} (loaddate=${LAST_DATE}) ==="
  trigger_dag_for_date "${REFRESH_MART_DAG}" "${LAST_DATE}" || echo "[WARN] Не удалось запустить ${REFRESH_MART_DAG}"
fi

echo "Waiting ${POST_WAIT_SEC}s..."
sleep "${POST_WAIT_SEC}"
echo "Backfill finished. Processed dates: ${COUNT} (last date: ${LAST_DATE})."