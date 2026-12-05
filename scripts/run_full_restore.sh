#!/usr/bin/env bash
set -euo pipefail

echo "=== 1. Остановка контейнеров и удаление volumes ==="
docker compose --profile migrate --profile vertica down -v --remove-orphans || true

echo "=== 2. Удаление локальных образов стека ==="
docker image rm -f \
  postgres:16-alpine \
  mongo:7 \
  apache/airflow:2.9.3-python3.11 \
  vertica/vertica-ce:latest || true

echo "=== 3. Проверка конфигурации compose ==="
docker compose config -q

echo "=== 4. Запуск postgres, mongo и airflow-init ==="
docker compose up -d postgres mongo
docker compose up airflow-init

echo "=== 5. Накат миграций через сервис migrate ==="
docker compose --profile migrate run --rm migrate

echo "=== 6. Запуск airflow-webserver и airflow-scheduler ==="
docker compose up -d airflow-webserver airflow-scheduler

echo "=== 7. Проверка схем и статусов сервисов ==="
docker compose ps
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "\dn"