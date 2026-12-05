from datetime import datetime, timedelta
import sys
from airflow import DAG
from airflow.operators.python import PythonOperator

for p in ("/opt/airflow/plugins", "/opt/airflow/mongo"):
    if p not in sys.path:
        sys.path.insert(0, p)

from dwh_common import get_pg_conn, ensure_audit_table, log_audit, resolve_loaddate
import init_or_etl

DEFAULT_ARGS = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "pool": "dwh_backfill_pool",
}


def _run_mongo_etl(**context):
    loaddate = resolve_loaddate(context).isoformat()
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
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


with DAG(
    dag_id="dag_mongo_logs",
    start_date=datetime(2026, 9, 6),
    end_date=datetime(2026, 12, 24),
    schedule="@daily",
    catchup=True,
    max_active_runs=2,
    default_args=DEFAULT_ARGS,
    tags=["mongo", "logs", "backfill"],
) as dag:
    PythonOperator(task_id="sync_mongo_logs", python_callable=_run_mongo_etl)