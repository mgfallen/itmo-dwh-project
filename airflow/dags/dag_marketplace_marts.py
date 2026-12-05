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

SQL_DIR = "/opt/airflow/sql/marts"
SEED_DIR = "/opt/airflow/data/seed/marts"

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "pool": "dwh_backfill_pool",
}


def _resolve_seed_file(candidates):
    for name in candidates:
        p = os.path.join(SEED_DIR, name)
        if os.path.exists(p):
            return p
    return None


def _get_table_columns(cur, target_table: str) -> set[str]:
    if "." in target_table:
        schema_name, table_name = target_table.split(".", 1)
    else:
        schema_name, table_name = "public", target_table
    cur.execute(
        """
        SELECT column_name
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
          AND is_generated = 'NEVER';
        """,
        (schema_name, table_name),
    )
    return {row[0] for row in cur.fetchall()}


def _init_marts_ddl(**context):
    loaddate = resolve_loaddate(context).isoformat()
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
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", 0, 0)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


def _load_marts_batch(**context):
    loaddate = resolve_loaddate(context).isoformat()
    conn = get_pg_conn()
    inserted = 0
    try:
        ensure_audit_table(conn)
        file_map = [
            (["user_order_log.csv"], "external_source.user_order_log", True),
            (["user_activity_log.csv"], "external_source.user_activity_log", True),
            (["customer_research.csv"], "external_source.customer_research", True),
            (["craft_market_craftsmans.csv"], "external_source.craft_market_craftsmans", False),
            (
                ["craft_market_masters_products.csv", "craft_market_masters_product.csv"],
                "external_source.craft_market_masters_products",
                False,
            ),
            (["craft_market_customers.csv", "craft_market_customers"], "external_source.craft_market_customers", False),
            (["craft_market_orders.csv"], "external_source.craft_market_orders", True),
        ]

        with conn.cursor() as cur:
            for candidates, target_table, filter_by_loaddate in file_map:
                fpath = _resolve_seed_file(candidates)
                if not fpath:
                    continue
                table_cols = _get_table_columns(cur, target_table)
                if not table_cols:
                    continue
                with open(fpath, "r", encoding="utf-8") as f:
                    reader = csv.DictReader(f)
                    csv_fields = reader.fieldnames or []
                    if not csv_fields:
                        continue
                    cols = [c for c in csv_fields if c in table_cols]
                    if not cols:
                        continue
                    rows = []
                    for r in reader:
                        if filter_by_loaddate and r.get("loaddate") and (r.get("loaddate") or "").strip() != loaddate:
                            continue
                        rows.append([r.get(col) if r.get(col) != "" else None for col in cols])

                if filter_by_loaddate and "loaddate" in table_cols:
                    cur.execute(f"DELETE FROM {target_table} WHERE loaddate = %s", (loaddate,))
                elif not filter_by_loaddate:
                    cur.execute(f"TRUNCATE TABLE {target_table};")

                if rows:
                    cols_sql = ", ".join(cols)
                    ph_sql = ", ".join(["%s"] * len(cols))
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

        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", inserted, 0)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", inserted, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_marketplace_marts",
    start_date=datetime(2026, 9, 6),
    end_date=datetime(2026, 12, 24),
    schedule="@daily",
    catchup=True,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["marts", "marketplace", "postgres", "backfill"],
) as dag:
    t_ddl = PythonOperator(task_id="init_marts_ddl", python_callable=_init_marts_ddl)
    t_load = PythonOperator(task_id="load_marts_batch", python_callable=_load_marts_batch)
    t_ddl >> t_load