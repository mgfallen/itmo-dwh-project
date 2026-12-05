#!/usr/bin/env bash
set -euo pipefail

mkdir -p logs
REPORT_FILE="logs/report_$(date +%Y%m%d_%H%M%S).log"
exec > >(tee -a "$REPORT_FILE") 2>&1

echo "Report saved to: $REPORT_FILE"
echo ""

echo "=== 1. ЧТО ГДЕ ЛЕЖАЛО (аудит загрузок по датам и DAG-ам) ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT
  audit_id,
  dag_id,
  task_id,
  loaddate,
  status,
  rows_inserted,
  rows_closed,
  logged_at
FROM etl_meta.etl_audit_log
ORDER BY audit_id DESC
LIMIT 30;"

echo "=== 2. ЧТО ГДЕ ЛЕЖИТ СЕЙЧАС — ОБЪЕКТЫ В POSTGRESQL ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT
  n.nspname AS schema_name,
  c.relname AS object_name,
  CASE c.relkind
    WHEN 'r' THEN 'table'
    WHEN 'p' THEN 'partitioned_table'
    WHEN 'v' THEN 'view'
    WHEN 'm' THEN 'matview'
    ELSE c.relkind::text
  END AS object_type,
  COALESCE(s.n_live_tup, 0) AS approx_rows
FROM pg_class c
JOIN pg_namespace n ON n.oid = c.relnamespace
LEFT JOIN pg_stat_user_tables s ON s.relid = c.oid
WHERE n.nspname IN ('anchor_tours', 'external_source', 'marts', 'etl_meta')
  AND c.relkind IN ('r', 'p', 'v', 'm')
ORDER BY n.nspname, object_type, c.relname;"

echo "=== 3. ФАКТИЧЕСКИЕ СЧЁТЧИКИ СТРОК (ANCHOR & MARTS) ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT 'anchor_tours.anchor_hotel' AS rel, COUNT(*) AS cnt FROM anchor_tours.anchor_hotel
UNION ALL SELECT 'anchor_tours.anchor_customer', COUNT(*) FROM anchor_tours.anchor_customer
UNION ALL SELECT 'anchor_tours.anchor_booking', COUNT(*) FROM anchor_tours.anchor_booking
UNION ALL SELECT 'anchor_tours.v_hotel_price_history', COUNT(*) FROM anchor_tours.v_hotel_price_history
UNION ALL SELECT 'anchor_tours.v_visa_expiry_issues', COUNT(*) FROM anchor_tours.v_visa_expiry_issues
UNION ALL SELECT 'marts.customer_monthly_mart', COUNT(*) FROM marts.customer_monthly_mart;"

echo "=== 4. ЧТО ГДЕ ЛЕЖИТ СЕЙЧАС — MONGODB (dwh_logs_db) ==="
docker compose exec -T mongo mongosh -u mongo_user -p mongo_pass --authenticationDatabase admin dwh_logs_db --quiet --eval "
db.getCollectionNames().sort().forEach(function(col) {
  print(col + ': ' + db.getCollection(col).countDocuments());
});
"