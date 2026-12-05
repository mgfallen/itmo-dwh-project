from datetime import datetime, timedelta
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

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "pool": "dwh_backfill_pool",
}


def _dedup_rows_by_key(rows: list[list], cols: list[str], key_cols: list[str]) -> list[list]:
    key_indices = [cols.index(k) for k in key_cols if k in cols]
    if not key_indices:
        return rows
    deduped = {}
    for row in rows:
        k = tuple(row[i] for i in key_indices)
        deduped[k] = row
    return list(deduped.values())


def _exec_sql_files(**context):
    loaddate = resolve_loaddate(context).isoformat()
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
            "07_analytics_and_dashboards.sql",
            "08_load_anchor_batch.sql",
        ]
        with conn.cursor() as cur:
            for fname in sql_files:
                fpath = os.path.join(SQL_DIR, fname)
                if os.path.exists(fpath):
                    with open(fpath, "r", encoding="utf-8") as f:
                        sql_text = f.read()
                    if sql_text.strip():
                        cur.execute(sql_text)
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", 0, 0)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


def _load_anchor_batch(**context):
    loaddate = resolve_loaddate(context).isoformat()
    conn = get_pg_conn()
    inserted_total = 0
    closed_total = 0
    try:
        ensure_audit_table(conn)
        staging_specs = [
            (
                "staging_hotels.csv",
                "anchor_tours.staging_hotels",
                ["loaddate", "hotel_bk", "hotel_name", "address", "stars", "price_per_night"],
                ["loaddate", "hotel_bk"],
            ),
            (
                "staging_flights.csv",
                "anchor_tours.staging_flights",
                [
                    "loaddate",
                    "flight_bk",
                    "airline_code",
                    "flight_date",
                    "flight_class_code",
                    "seat_no",
                    "flight_price",
                ],
                ["loaddate", "flight_bk"],
            ),
            (
                "staging_visas.csv",
                "anchor_tours.staging_visas",
                ["loaddate", "visa_bk", "country_bk", "visa_type_code", "issue_date", "expiry_date", "visa_status"],
                ["loaddate", "visa_bk"],
            ),
            (
                "staging_customers.csv",
                "anchor_tours.staging_customers",
                ["loaddate", "customer_bk", "full_name", "passport_num"],
                ["loaddate", "customer_bk"],
            ),
            (
                "staging_tours.csv",
                "anchor_tours.staging_tours",
                [
                    "loaddate",
                    "tour_bk",
                    "country_bk",
                    "hotel_bk",
                    "flight_bk",
                    "visa_bk",
                    "tour_start_date",
                    "tour_end_date",
                    "checkin_date",
                    "checkout_date",
                ],
                ["loaddate", "tour_bk"],
            ),
            (
                "staging_bookings.csv",
                "anchor_tours.staging_bookings",
                [
                    "loaddate",
                    "booking_bk",
                    "customer_bk",
                    "tour_bk",
                    "booking_created_date",
                    "booking_status_code",
                    "booking_total",
                ],
                ["loaddate", "booking_bk"],
            ),
        ]

        with conn.cursor() as cur:
            for csv_name, table_name, cols, key_cols in staging_specs:
                fpath = os.path.join(SEED_DIR, csv_name)
                if not os.path.exists(fpath):
                    continue
                cur.execute(f"DELETE FROM {table_name} WHERE loaddate = %s", (loaddate,))
                with open(fpath, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    rows = []
                    for r in reader:
                        if (r.get("loaddate") or "").strip() == loaddate:
                            rows.append([r.get(c) if r.get(c) != "" else None for c in cols])
                rows = _dedup_rows_by_key(rows, cols, key_cols)
                if rows:
                    placeholders = ", ".join(["%s"] * len(cols))
                    col_list = ", ".join(cols)
                    update_cols = [c for c in cols if c not in key_cols]
                    if update_cols:
                        set_clause = ", ".join([f"{c} = EXCLUDED.{c}" for c in update_cols])
                        conflict_sql = (
                            f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) "
                            f"ON CONFLICT ({', '.join(key_cols)}) DO UPDATE SET {set_clause}"
                        )
                    else:
                        conflict_sql = (
                            f"INSERT INTO {table_name} ({col_list}) VALUES ({placeholders}) "
                            f"ON CONFLICT ({', '.join(key_cols)}) DO NOTHING"
                        )
                    cur.executemany(conflict_sql, rows)
                    inserted_total += len(rows)

            cur.execute("SELECT rows_inserted, rows_closed FROM anchor_tours.sp_load_anchor_batch(%s::date);", (loaddate,))
            sp_row = cur.fetchone()
            if sp_row:
                inserted_total += int(sp_row[0] or 0)
                closed_total = int(sp_row[1] or 0)

        log_audit(
            conn,
            context["dag"].dag_id,
            context["task"].task_id,
            loaddate,
            "SUCCESS",
            inserted_total,
            closed_total,
        )
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(
            conn,
            context["dag"].dag_id,
            context["task"].task_id,
            loaddate,
            "FAILED",
            inserted_total,
            closed_total,
            str(exc),
        )
        conn.commit()
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_anchor_tours",
    start_date=datetime(2026, 9, 6),
    end_date=datetime(2026, 12, 24),
    schedule="@daily",
    catchup=True,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["anchor", "tours", "postgres", "backfill"],
) as dag:
    t_ddl = PythonOperator(task_id="init_anchor_ddl", python_callable=_exec_sql_files)
    t_load = PythonOperator(task_id="load_anchor_batch", python_callable=_load_anchor_batch)
    t_ddl >> t_load