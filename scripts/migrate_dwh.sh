#!/usr/bin/env bash
set -euo pipefail

echo "Applying SQL migrations to dwh_practice..."

apply_sql() {
  local f="$1"
  echo " -> $f"
  docker compose exec -T postgres psql -v ON_ERROR_STOP=1 -U dwh_user -d dwh_practice -f - < "$f"
}

for f in sql/*.sql; do
  [ -f "$f" ] || continue
  apply_sql "$f"
done

for f in sql/*/*.sql; do
  [ -f "$f" ] || continue
  apply_sql "$f"
done

echo "Migrations completed."