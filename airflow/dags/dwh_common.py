from __future__ import annotations

import logging
import os
from contextlib import contextmanager
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Callable, Iterator

import psycopg2
from psycopg2.extras import RealDictCursor

logger = logging.getLogger("dwh_common")

PROJECT_ROOT = Path(os.environ.get("DWH_PROJECT_ROOT", "/opt/airflow"))
SQL_ROOT = PROJECT_ROOT / "sql"
DATA_ROOT = PROJECT_ROOT / "data"


def resolve_loaddate(context: dict[str, Any]) -> date:
    """Извлекает дату батча из dag_run.conf['loaddate'], затем из ds или DEFAULT_LOADDATE."""
    dag_run = context.get("dag_run")
    conf_date = None
    if dag_run and isinstance(dag_run.conf, dict):
        conf_date = dag_run.conf.get("loaddate")

    raw_val = conf_date or context.get("ds") or os.environ.get("DEFAULT_LOADDATE", "2026-12-01")
    return datetime.strptime(str(raw_val)[:10], "%Y-%m-%d").date()


@contextmanager
def pg_connection(autocommit: bool = False) -> Iterator[psycopg2.extensions.connection]:
    conn = psycopg2.connect(
        host=os.environ.get("PG_HOST", "postgres"),
        port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("PG_DB", "dwh_practice"),
        user=os.environ.get("PG_USER", "dwh_user"),
        password=os.environ.get("PG_PASSWORD", "dwh_pass"),
    )
    conn.autocommit = autocommit
    try:
        yield conn
        if not autocommit:
            conn.commit()
    except Exception:
        if not autocommit:
            conn.rollback()
        raise
    finally:
        conn.close()


def get_pg_conn() -> psycopg2.extensions.connection:
    return psycopg2.connect(
        host=os.environ.get("PG_HOST", "postgres"),
        port=int(os.environ.get("PG_PORT", "5432")),
        dbname=os.environ.get("PG_DB", "dwh_practice"),
        user=os.environ.get("PG_USER", "dwh_user"),
        password=os.environ.get("PG_PASSWORD", "dwh_pass"),
    )


def ensure_audit_table(conn: psycopg2.extensions.connection) -> None:
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE SCHEMA IF NOT EXISTS etl_meta;
            CREATE TABLE IF NOT EXISTS etl_meta.etl_audit_log (
                audit_id BIGSERIAL PRIMARY KEY,
                dag_id TEXT NOT NULL,
                task_id TEXT NOT NULL,
                loaddate DATE NOT NULL,
                status TEXT NOT NULL,
                rows_inserted BIGINT NOT NULL DEFAULT 0,
                rows_closed BIGINT NOT NULL DEFAULT 0,
                rows_affected BIGINT NOT NULL DEFAULT 0,
                error_message TEXT,
                started_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
                finished_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            );
            CREATE INDEX IF NOT EXISTS idx_audit_dag_task_date
                ON etl_meta.etl_audit_log (dag_id, task_id, loaddate);
            """
        )


def log_audit(
    conn: psycopg2.extensions.connection,
    dag_id: str,
    task_id: str,
    loaddate: Any,
    status: str,
    rows_inserted: int = 0,
    rows_closed: int = 0,
    error_message: str | None = None,
    started_at: datetime | None = None,
) -> None:
    start_ts = started_at or datetime.now(timezone.utc)
    finished_ts = datetime.now(timezone.utc)
    ld_val = (
        loaddate
        if isinstance(loaddate, date)
        else datetime.strptime(str(loaddate)[:10], "%Y-%m-%d").date()
    )
    ensure_audit_table(conn)
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO etl_meta.etl_audit_log (
                dag_id, task_id, loaddate, status,
                rows_inserted, rows_closed, rows_affected,
                error_message, started_at, finished_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s);
            """,
            (
                dag_id,
                task_id,
                ld_val,
                status,
                rows_inserted,
                rows_closed,
                rows_inserted + rows_closed,
                error_message,
                start_ts,
                finished_ts,
            ),
        )


def log_audit_event(
    dag_id: str,
    task_id: str,
    loaddate: date,
    status: str,
    started_at: datetime,
    rows_inserted: int = 0,
    rows_closed: int = 0,
    error_message: str | None = None,
) -> None:
    try:
        with pg_connection(autocommit=False) as conn:
            log_audit(
                conn=conn,
                dag_id=dag_id,
                task_id=task_id,
                loaddate=loaddate,
                status=status,
                rows_inserted=rows_inserted,
                rows_closed=rows_closed,
                error_message=error_message,
                started_at=started_at,
            )
    except Exception as exc:
        logger.error("Failed to write audit log for %s.%s (%s): %s", dag_id, task_id, loaddate, exc)


def run_audited_step(
    context: dict[str, Any],
    step_name: str,
    fn: Callable[[psycopg2.extensions.connection, date], tuple[int, int]],
) -> dict[str, Any]:
    dag_id = context["dag"].dag_id
    task_id = context["task"].task_id
    loaddate = resolve_loaddate(context)
    started_at = datetime.now(timezone.utc)

    logger.info("Start step=%s dag=%s task=%s loaddate=%s", step_name, dag_id, task_id, loaddate)
    try:
        with pg_connection(autocommit=False) as conn:
            ensure_audit_table(conn)
            inserted, closed = fn(conn, loaddate)

        log_audit_event(
            dag_id=dag_id,
            task_id=f"{task_id}:{step_name}",
            loaddate=loaddate,
            status="SUCCESS",
            started_at=started_at,
            rows_inserted=inserted,
            rows_closed=closed,
        )
        return {
            "loaddate": loaddate.isoformat(),
            "step": step_name,
            "rows_inserted": inserted,
            "rows_closed": closed,
        }
    except Exception as exc:
        log_audit_event(
            dag_id=dag_id,
            task_id=f"{task_id}:{step_name}",
            loaddate=loaddate,
            status="FAILED",
            started_at=started_at,
            error_message=str(exc)[:2000],
        )
        raise


def execute_sql_file(conn: psycopg2.extensions.connection, relative_sql_path: str) -> None:
    sql_path = SQL_ROOT / relative_sql_path
    sql_text = sql_path.read_text(encoding="utf-8")
    with conn.cursor() as cur:
        cur.execute(sql_text)


def apply_scd2_attribute(
    conn: psycopg2.extensions.connection,
    *,
    attr_table: str,
    anchor_id_col: str,
    value_col: str,
    source_sql: str,
    loaddate: date,
    extra_select_sql: str = "",
) -> tuple[int, int]:
    """Идемпотентный SCD Type 2 для таблицы атрибута в схеме anchor_tours."""
    prev_day = loaddate - timedelta(days=1)
    with conn.cursor() as cur:
        close_sql = f"""
            WITH src AS (
                {source_sql}
            ),
            curr AS (
                SELECT DISTINCT ON ({anchor_id_col})
                    hist_id,
                    {anchor_id_col},
                    {value_col},
                    valid_from,
                    valid_to
                FROM anchor_tours.{attr_table}
                WHERE valid_to = DATE '9999-12-31'
                ORDER BY {anchor_id_col}, valid_from DESC, hist_id DESC
            )
            UPDATE anchor_tours.{attr_table} tgt
            SET valid_to = GREATEST(%s::date, curr.valid_from)
            FROM src, curr
            WHERE tgt.hist_id = curr.hist_id
              AND src.anchor_id = curr.{anchor_id_col}
              AND src.new_value IS DISTINCT FROM curr.{value_col}
              AND curr.valid_from < %s::date
              AND tgt.valid_to = DATE '9999-12-31';
        """
        cur.execute(close_sql, (prev_day, loaddate))
        closed_count = cur.rowcount or 0

        extra_cols_target = f", {extra_select_sql}" if extra_select_sql else ""
        extra_cols_src = f", src.{extra_select_sql}" if extra_select_sql else ""
        insert_sql = f"""
            WITH src AS (
                {source_sql}
            ),
            curr AS (
                SELECT DISTINCT ON ({anchor_id_col})
                    {anchor_id_col},
                    {value_col},
                    valid_from,
                    valid_to
                FROM anchor_tours.{attr_table}
                WHERE valid_to = DATE '9999-12-31'
                ORDER BY {anchor_id_col}, valid_from DESC, hist_id DESC
            )
            INSERT INTO anchor_tours.{attr_table} (
                {anchor_id_col},
                {value_col},
                valid_from,
                valid_to,
                loaddate
                {extra_cols_target}
            )
            SELECT DISTINCT
                src.anchor_id,
                src.new_value,
                %s::date AS valid_from,
                DATE '9999-12-31' AS valid_to,
                %s::date AS loaddate
                {extra_cols_src}
            FROM src
            LEFT JOIN curr
              ON curr.{anchor_id_col} = src.anchor_id
            WHERE src.new_value IS NOT NULL
              AND (
                  curr.{anchor_id_col} IS NULL
                  OR curr.{value_col} IS DISTINCT FROM src.new_value
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM anchor_tours.{attr_table} ex
                  WHERE ex.{anchor_id_col} = src.anchor_id
                    AND ex.valid_from = %s::date
                    AND ex.{value_col} IS NOT DISTINCT FROM src.new_value
              );
        """
        cur.execute(insert_sql, (loaddate, loaddate, loaddate))
        inserted_count = cur.rowcount or 0

    return inserted_count, closed_count


def fetch_dicts(conn: psycopg2.extensions.connection, query: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    with conn.cursor(cursor_factory=RealDictCursor) as cur:
        cur.execute(query, params)
        return [dict(row) for row in cur.fetchall()]
