#!/usr/bin/env bash
set -euo pipefail

echo "=== Schemas in dwh_practice ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "\dn"

echo "=== Audit log ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT dag_id, task_id, loaddate, status, rows_inserted, rows_closed
FROM etl_meta.etl_audit_log
ORDER BY audit_id DESC
LIMIT 25;"

echo "=== Anchor: HTL-001 price history (SCD Type 2) ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT hotel_bk, hotel_name, price_per_night, valid_from, valid_to, is_current
FROM anchor_tours.v_hotel_price_history
WHERE hotel_bk = 'HTL-001';"

echo "=== Anchor: Visa expiry issues ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT customer_bk, full_name, booking_bk, tour_bk, flight_date, visa_expiry_date, days_expired_before_flight
FROM anchor_tours.v_visa_expiry_issues;"

echo "=== Marts: customer_monthly_mart ==="
docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT
  customer_id, full_name, total_spent, platform_commission_10pct,
  orders_count, median_days_to_complete, top_category, top_craftsman_id,
  report_year, report_month
FROM marts.customer_monthly_mart
ORDER BY report_year, report_month, customer_id;"

echo "=== MongoDB collections ==="
docker compose exec -T mongo mongosh -u mongo_user -p mongo_pass --authenticationDatabase admin dwh_logs_db --eval "
print('restaurant:', db.restaurant.countDocuments());
print('clients:', db.clients.countDocuments());
print('orders:', db.orders.countDocuments());
"

echo "=== Idempotency check (re-run 2026-12-01 for dag_anchor_tours) ==="
docker compose exec -T airflow-webserver airflow dags trigger \
  --sync \
  --conf '{"loaddate": "2026-12-01"}' \
  dag_anchor_tours

docker compose exec -T postgres psql -U dwh_user -d dwh_practice -c "
SELECT
  (SELECT COUNT(*) FROM anchor_tours.anchor_hotel) AS hotels,
  (SELECT COUNT(*) FROM anchor_tours.anchor_customer) AS customers,
  (SELECT COUNT(*) FROM anchor_tours.anchor_booking) AS bookings,
  (SELECT COUNT(*) FROM anchor_tours.v_hotel_price_history WHERE hotel_bk = 'HTL-001') AS htl001_versions;"
