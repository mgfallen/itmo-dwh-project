mkdir -p scripts

cat << 'EOF' > scripts/setup_dags.sh
#!/usr/bin/env bash
set -euo pipefail

mkdir -p airflow/dags

cat << 'INNER_EOF' > airflow/dags/dag_anchor_tours.py
from datetime import datetime
import os
import sys
import csv
from airflow import DAG
from airflow.operators.python import PythonOperator

for p in ("/opt/airflow/plugins", "/opt/airflow/mongo"):
    if p not in sys.path:
        sys.path.insert(0, p)

from dwh_common import get_pg_conn, ensure_audit_table, log_audit, resolve_loaddate

SQL_DIR = "/opt/airflow/sql/anchor"
SEED_DIR = "/opt/airflow/data/seed/anchor"


def _exec_sql_files(**context):
    loaddate = resolve_loaddate(context)
    conn = get_pg_conn()
    try:
        ensure_audit_table(conn)
        sql_files = [
            "01_schema_and_knots.sql",
            "02_anchors.sql",
            "03_attributes.sql",
            "04_ties.sql",
            "05_staging.sql",
            "06_report.sql",
        ]
        with conn.cursor() as cur:
            for fname in sql_files:
                fpath = os.path.join(SQL_DIR, fname)
                if os.path.exists(fpath):
                    with open(fpath, "r", encoding="utf-8") as f:
                        sql_text = f.read()
                    if sql_text.strip():
                        cur.execute(sql_text)
        conn.commit()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", 0, 0)
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        raise
    finally:
        conn.close()


def _load_anchor_batch(**context):
    loaddate = resolve_loaddate(context)
    conn = get_pg_conn()
    inserted_total = 0
    closed_total = 0
    try:
        ensure_audit_table(conn)
        staging_specs = [
            ("staging_hotels.csv", "anchor_tours.staging_hotels",
             ["loaddate", "hotel_bk", "hotel_name", "address", "stars", "price_per_night"]),
            ("staging_flights.csv", "anchor_tours.staging_flights",
             ["loaddate", "flight_bk", "airline_code", "flight_date", "flight_class_code", "seat_no", "flight_price"]),
            ("staging_visas.csv", "anchor_tours.staging_visas",
             ["loaddate", "visa_bk", "country_bk", "visa_type_code", "issue_date", "expiry_date", "visa_status"]),
            ("staging_customers.csv", "anchor_tours.staging_customers",
             ["loaddate", "customer_bk", "full_name", "passport_num"]),
            ("staging_tours.csv", "anchor_tours.staging_tours",
             ["loaddate", "tour_bk", "country_bk", "hotel_bk", "flight_bk", "visa_bk", "tour_start_date", "tour_end_date", "checkin_date", "checkout_date"]),
            ("staging_bookings.csv", "anchor_tours.staging_bookings",
             ["loaddate", "booking_bk", "customer_bk", "tour_bk", "booking_created_date", "booking_status_code", "booking_total"]),
        ]

        with conn.cursor() as cur:
            for csv_name, table_name, cols in staging_specs:
                fpath = os.path.join(SEED_DIR, csv_name)
                if not os.path.exists(fpath):
                    continue
                cur.execute(f"DELETE FROM {table_name} WHERE loaddate = %s", (loaddate,))
                with open(fpath, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    rows = []
                    for r in reader:
                        if r.get("loaddate") == loaddate:
                            rows.append([r.get(c) if r.get(c) != "" else None for c in cols])
                if rows:
                    placeholders = ", ".join(["%s"] * len(cols))
                    col_list = ", ".join(cols)
                    cur.executemany(
                        f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders})",
                        rows,
                    )
                    inserted_total += len(rows)

            for fn_sql in [
                "SELECT anchor_tours.sp_load_anchor_batch(%s::date);",
                "SELECT anchor_tours.load_anchor_batch(%s::date);",
            ]:
                try:
                    cur.execute("SAVEPOINT sp_anchor_fn;")
                    cur.execute(fn_sql, (loaddate,))
                    cur.execute("RELEASE SAVEPOINT sp_anchor_fn;")
                    break
                except Exception:
                    cur.execute("ROLLBACK TO SAVEPOINT sp_anchor_fn;")

        conn.commit()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", inserted_total, closed_total)
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", inserted_total, closed_total, str(exc))
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_anchor_tours",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["anchor", "tours", "postgres"],
) as dag:
    t_ddl = PythonOperator(task_id="init_anchor_ddl", python_callable=_exec_sql_files)
    t_load = PythonOperator(task_id="load_anchor_batch", python_callable=_load_anchor_batch)
    t_ddl >> t_load
INNER_EOF

cat << 'INNER_EOF' > airflow/dags/dag_marketplace_marts.py
from datetime import datetime
import os
import sys
import csv
from airflow import DAG
from airflow.operators.python import PythonOperator

for p in ("/opt/airflow/plugins", "/opt/airflow/mongo"):
    if p not in sys.path:
        sys.path.insert(0, p)

from dwh_common import get_pg_conn, ensure_audit_table, log_audit, resolve_loaddate

SQL_DIR = "/opt/airflow/sql/marts"
SEED_DIR = "/opt/airflow/data/seed/marts"


def _resolve_seed_file(candidates):
    for name in candidates:
        p = os.path.join(SEED_DIR, name)
        if os.path.exists(p):
            return p
    return None


def _init_marts_ddl(**context):
    loaddate = resolve_loaddate(context)
    conn = get_pg_conn()
    try:
        ensure_audit_table(conn)
        with conn.cursor() as cur:
            for fname in ("01_external_source.sql", "02_marketplace_mart.sql"):
                fpath = os.path.join(SQL_DIR, fname)
                if os.path.exists(fpath):
                    with open(fpath, "r", encoding="utf-8") as f:
                        sql_text = f.read()
                    if sql_text.strip():
                        cur.execute(sql_text)
        conn.commit()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", 0, 0)
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        raise
    finally:
        conn.close()


def _load_marts_batch(**context):
    loaddate = resolve_loaddate(context)
    conn = get_pg_conn()
    inserted = 0
    try:
        ensure_audit_table(conn)
        file_map = [
            (["user_order_log.csv"], "external_source.user_order_log", True),
            (["user_activity_log.csv"], "external_source.user_activity_log", True),
            (["customer_research.csv"], "external_source.customer_research", True),
            (["craft_market_craftsmans.csv"], "external_source.craft_market_craftsmans", False),
            (["craft_market_masters_products.csv", "craft_market_masters_product.csv"], "external_source.craft_market_masters_products", False),
            (["craft_market_customers.csv", "craft_market_customers"], "external_source.craft_market_customers", False),
            (["craft_market_orders.csv"], "external_source.craft_market_orders", True),
        ]

        with conn.cursor() as cur:
            for candidates, target_table, filter_by_loaddate in file_map:
                fpath = _resolve_seed_file(candidates)
                if not fpath:
                    continue
                with open(fpath, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    fieldnames = reader.fieldnames or []
                    if not fieldnames:
                        continue
                    rows = []
                    for r in reader:
                        if filter_by_loaddate and r.get("loaddate") and r.get("loaddate") != loaddate:
                            continue
                        rows.append([r.get(col) if r.get(col) != "" else None for col in fieldnames])

                if filter_by_loaddate and "loaddate" in fieldnames:
                    cur.execute(f"DELETE FROM {target_table} WHERE loaddate = %s", (loaddate,))
                elif not filter_by_loaddate:
                    cur.execute(f"TRUNCATE TABLE {target_table};")

                if rows:
                    cols_sql = ", ".join(fieldnames)
                    ph_sql = ", ".join(["%s"] * len(fieldnames))
                    cur.executemany(f"INSERT INTO {target_table} ({cols_sql}) VALUES ({ph_sql})", rows)
                    inserted += len(rows)

            for fn_sql in [
                "SELECT marts.refresh_customer_monthly_mart(%s::date);",
                "SELECT marts.sp_load_marketplace_marts(%s::date);",
            ]:
                try:
                    cur.execute("SAVEPOINT sp_mart_fn;")
                    cur.execute(fn_sql, (loaddate,))
                    cur.execute("RELEASE SAVEPOINT sp_mart_fn;")
                    break
                except Exception:
                    cur.execute("ROLLBACK TO SAVEPOINT sp_mart_fn;")

        conn.commit()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", inserted, 0)
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", inserted, 0, str(exc))
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_marketplace_marts",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["marts", "marketplace", "postgres"],
) as dag:
    t_ddl = PythonOperator(task_id="init_marts_ddl", python_callable=_init_marts_ddl)
    t_load = PythonOperator(task_id="load_marts_batch", python_callable=_load_marts_batch)
    t_ddl >> t_load
INNER_EOF

cat << 'INNER_EOF' > airflow/dags/dag_mongo_logs.py
from datetime import datetime
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator

for p in ("/opt/airflow/plugins", "/opt/airflow/mongo"):
    if p not in sys.path:
        sys.path.insert(0, p)

from dwh_common import get_pg_conn, ensure_audit_table, log_audit, resolve_loaddate
import init_or_etl


def _run_mongo_etl(**context):
    loaddate = resolve_loaddate(context)
    conn = get_pg_conn()
    try:
        ensure_audit_table(conn)
        result = None
        if hasattr(init_or_etl, "run_etl"):
            result = init_or_etl.run_etl(loaddate)
        elif hasattr(init_or_etl, "main"):
            result = init_or_etl.main(loaddate)
        rows_cnt = int(result) if isinstance(result, (int, float)) else 0
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", rows_cnt, 0)
    except Exception as exc:
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_mongo_logs",
    start_date=datetime(2026, 12, 1),
    schedule=None,
    catchup=False,
    tags=["mongo", "logs"],
) as dag:
    PythonOperator(task_id="sync_mongo_logs", python_callable=_run_mongo_etl)
INNER_EOF

sleep 10
docker compose exec -T airflow-webserver airflow dags list-import-errors
docker compose exec -T airflow-webserver airflow dags list
EOF

cat << 'EOF' > scripts/run_backfill.sh
#!/usr/bin/env bash
set -euo pipefail

if [ "$#" -gt 0 ]; then
  DATES=("$@")
else
  DATES=("2026-12-01" "2026-12-02" "2026-12-03")
fi

DAGS=("dag_anchor_tours" "dag_marketplace_marts" "dag_mongo_logs")

for d in "${DATES[@]}"; do
  echo "=== loaddate=${d} ==="
  for dag_id in "${DAGS[@]}"; do
    echo "Triggering ${dag_id} (${d})..."
    docker compose exec -T airflow-webserver airflow dags trigger \
      --sync \
      --conf "{\"loaddate\": \"${d}\"}" \
      "${dag_id}"
  done
done

echo "Backfill finished."
EOF

cat << 'EOF' > scripts/verify_dwh.sh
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
EOF

chmod +x scripts/setup_dags.sh scripts/run_backfill.sh scripts/verify_dwh.sh
./scripts/setup_dags.sh
./scripts/run_backfill.sh
./scripts/verify_dwh.sh