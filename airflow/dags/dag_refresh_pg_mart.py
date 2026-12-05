from datetime import datetime, timedelta
import base64
import json
import os
import sys
from urllib import request, error

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

for p in ("/opt/airflow/plugins", "/opt/airflow/mongo"):
    if p not in sys.path:
        sys.path.insert(0, p)

from dwh_common import get_pg_conn, ensure_audit_table, log_audit, resolve_loaddate  # noqa: E402


MART_DDL_SQL = """
CREATE SCHEMA IF NOT EXISTS anchor_tours_mart;

CREATE TABLE IF NOT EXISTS anchor_tours_mart.daily_booking_stats (
    booking_date DATE NOT NULL,
    booking_quarter DATE NOT NULL,
    destination_country VARCHAR(128) NOT NULL,
    bookings_count INT NOT NULL,
    avg_tour_cost_at_booking NUMERIC(14,2),
    total_tour_revenue NUMERIC(14,2),
    loaddate DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_daily_booking_stats_loaddate
    ON anchor_tours_mart.daily_booking_stats (loaddate, booking_date);

CREATE TABLE IF NOT EXISTS anchor_tours_mart.booking_cost_detail (
    booking_id BIGINT NOT NULL,
    booking_bk VARCHAR(64) NOT NULL,
    customer_bk VARCHAR(64) NOT NULL,
    tour_bk VARCHAR(64) NOT NULL,
    booking_created_date DATE NOT NULL,
    hotel_price_per_night_at_booking NUMERIC(12,2),
    hotel_nights INT,
    hotel_total_at_booking NUMERIC(14,2),
    flight_price_at_booking NUMERIC(12,2),
    reconstructed_tour_cost_at_booking NUMERIC(14,2),
    recorded_booking_total NUMERIC(14,2),
    destination_country VARCHAR(128),
    season_name VARCHAR(32),
    loaddate DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_booking_cost_detail_loaddate
    ON anchor_tours_mart.booking_cost_detail (loaddate, booking_created_date);

CREATE TABLE IF NOT EXISTS anchor_tours_mart.hotel_occupancy_monthly (
    hotel_id BIGINT NOT NULL,
    hotel_bk VARCHAR(64) NOT NULL,
    hotel_name VARCHAR(256) NOT NULL,
    occupancy_month DATE NOT NULL,
    booked_nights INT NOT NULL,
    avg_stay_nights NUMERIC(10,2),
    loaddate DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_hotel_occupancy_monthly_loaddate
    ON anchor_tours_mart.hotel_occupancy_monthly (loaddate, occupancy_month);

CREATE TABLE IF NOT EXISTS anchor_tours_mart.visa_expiry_issues (
    customer_id BIGINT NOT NULL,
    customer_bk VARCHAR(64) NOT NULL,
    full_name VARCHAR(256),
    booking_bk VARCHAR(64) NOT NULL,
    tour_bk VARCHAR(64) NOT NULL,
    visa_bk VARCHAR(64) NOT NULL,
    flight_date DATE NOT NULL,
    visa_expiry_date DATE NOT NULL,
    days_expired_before_flight INT NOT NULL,
    loaddate DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_visa_expiry_issues_loaddate
    ON anchor_tours_mart.visa_expiry_issues (loaddate, flight_date);

CREATE TABLE IF NOT EXISTS anchor_tours_mart.flight_price_monthly (
    flight_month DATE NOT NULL,
    year_month VARCHAR(7) NOT NULL,
    avg_flight_price NUMERIC(12,2),
    flights_count INT NOT NULL,
    loaddate DATE NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
CREATE INDEX IF NOT EXISTS ix_flight_price_monthly_loaddate
    ON anchor_tours_mart.flight_price_monthly (loaddate, flight_month);
"""


def _ensure_mart_ddl(**context) -> None:
    loaddate = resolve_loaddate(context).isoformat()
    conn = get_pg_conn()
    try:
        ensure_audit_table(conn)
        with conn.cursor() as cur:
            cur.execute(MART_DDL_SQL)
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", 0, 0)
        conn.commit()
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


def _refresh_pg_mart(**context) -> dict[str, int]:
    loaddate = resolve_loaddate(context).isoformat()
    conn = get_pg_conn()
    counts = {}
    try:
        ensure_audit_table(conn)
        with conn.cursor() as cur:
            cur.execute("""
                DO $$
                BEGIN
                    IF EXISTS (
                        SELECT 1 FROM pg_matviews
                        WHERE schemaname = 'anchor_tours' AND matviewname = 'mv_daily_booking_stats'
                    ) THEN
                        REFRESH MATERIALIZED VIEW anchor_tours.mv_daily_booking_stats;
                    END IF;
                END$$;
            """)

            cur.execute("DELETE FROM anchor_tours_mart.daily_booking_stats WHERE loaddate = %s::date;", (loaddate,))
            cur.execute(
                """
                INSERT INTO anchor_tours_mart.daily_booking_stats (
                    booking_date, booking_quarter, destination_country,
                    bookings_count, avg_tour_cost_at_booking, total_tour_revenue, loaddate
                )
                SELECT
                    booking_date,
                    booking_quarter,
                    COALESCE(destination_country, 'Не указано') AS destination_country,
                    bookings_count::int AS bookings_count,
                    avg_tour_cost_at_booking,
                    total_tour_revenue,
                    %s::date AS loaddate
                FROM anchor_tours.mv_daily_booking_stats
                WHERE booking_date = %s::date;
                """,
                (loaddate, loaddate),
            )
            counts["daily_booking_stats"] = cur.rowcount or 0

            cur.execute("DELETE FROM anchor_tours_mart.booking_cost_detail WHERE loaddate = %s::date;", (loaddate,))
            cur.execute(
                """
                INSERT INTO anchor_tours_mart.booking_cost_detail (
                    booking_id, booking_bk, customer_bk, tour_bk, booking_created_date,
                    hotel_price_per_night_at_booking, hotel_nights, hotel_total_at_booking,
                    flight_price_at_booking, reconstructed_tour_cost_at_booking,
                    recorded_booking_total, destination_country, season_name, loaddate
                )
                SELECT
                    booking_id, booking_bk, customer_bk, tour_bk, booking_created_date,
                    hotel_price_per_night_at_booking, hotel_nights::int, hotel_total_at_booking,
                    flight_price_at_booking, reconstructed_tour_cost_at_booking,
                    recorded_booking_total, destination_country, season_name,
                    %s::date AS loaddate
                FROM anchor_tours.v_booking_cost_at_booking_date
                WHERE booking_created_date = %s::date;
                """,
                (loaddate, loaddate),
            )
            counts["booking_cost_detail"] = cur.rowcount or 0

            cur.execute("DELETE FROM anchor_tours_mart.hotel_occupancy_monthly WHERE loaddate = %s::date;", (loaddate,))
            cur.execute(
                """
                INSERT INTO anchor_tours_mart.hotel_occupancy_monthly (
                    hotel_id, hotel_bk, hotel_name, occupancy_month,
                    booked_nights, avg_stay_nights, loaddate
                )
                SELECT
                    hotel_id, hotel_bk, hotel_name, occupancy_month,
                    booked_nights::int, avg_stay_nights,
                    %s::date AS loaddate
                FROM anchor_tours.v_hotel_occupancy_monthly;
                """,
                (loaddate,),
            )
            counts["hotel_occupancy_monthly"] = cur.rowcount or 0

            cur.execute("DELETE FROM anchor_tours_mart.visa_expiry_issues WHERE loaddate = %s::date;", (loaddate,))
            cur.execute(
                """
                INSERT INTO anchor_tours_mart.visa_expiry_issues (
                    customer_id, customer_bk, full_name, booking_bk, tour_bk, visa_bk,
                    flight_date, visa_expiry_date, days_expired_before_flight, loaddate
                )
                SELECT
                    customer_id, customer_bk, full_name, booking_bk, tour_bk, visa_bk,
                    flight_date, visa_expiry_date, days_expired_before_flight::int,
                    %s::date AS loaddate
                FROM anchor_tours.v_visa_expiry_issues;
                """,
                (loaddate,),
            )
            counts["visa_expiry_issues"] = cur.rowcount or 0

            cur.execute("DELETE FROM anchor_tours_mart.flight_price_monthly WHERE loaddate = %s::date;", (loaddate,))
            cur.execute(
                """
                INSERT INTO anchor_tours_mart.flight_price_monthly (
                    flight_month, year_month, avg_flight_price, flights_count, loaddate
                )
                SELECT
                    flight_month, year_month, avg_flight_price, flights_count::int,
                    %s::date AS loaddate
                FROM anchor_tours.v_dash4_flight_price_monthly;
                """,
                (loaddate,),
            )
            counts["flight_price_monthly"] = cur.rowcount or 0

            for tbl in counts:
                cur.execute(f"ANALYZE anchor_tours_mart.{tbl};")

        total_rows = sum(counts.values())
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "SUCCESS", total_rows, 0)
        conn.commit()
        return counts
    except Exception as exc:
        conn.rollback()
        log_audit(conn, context["dag"].dag_id, context["task"].task_id, loaddate, "FAILED", 0, 0, str(exc))
        conn.commit()
        raise
    finally:
        conn.close()


def _notify_grafana_after_dag(**context) -> None:
    loaddate = resolve_loaddate(context).isoformat()
    grafana_url = os.environ.get("GRAFANA_URL", "http://grafana:3000").rstrip("/")
    grafana_user = os.environ.get("GF_SECURITY_ADMIN_USER", os.environ.get("GF_ADMIN_USER", "admin"))
    grafana_pass = os.environ.get("GF_SECURITY_ADMIN_PASSWORD", os.environ.get("GF_ADMIN_PASSWORD", "admin"))

    payload = json.dumps({
        "text": f"DAG обновил витрину anchor_tours_mart за loaddate={loaddate}",
        "tags": ["airflow", "pg_mart", f"loaddate:{loaddate}"],
    }).encode("utf-8")

    req = request.Request(
        f"{grafana_url}/api/annotations",
        data=payload,
        method="POST",
        headers={"Content-Type": "application/json"},
    )
    token = base64.b64encode(f"{grafana_user}:{grafana_pass}".encode("utf-8")).decode("ascii")
    req.add_header("Authorization", f"Basic {token}")

    try:
        with request.urlopen(req, timeout=5) as resp:
            print(f"[grafana_notify] status={resp.status} loaddate={loaddate}")
    except error.URLError as exc:
        print(f"[grafana_notify] skipped annotation: {exc}")


default_args = {
    "owner": "dwh",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(seconds=15),
    "pool": "dwh_backfill_pool",
}

with DAG(
    dag_id="dag_refresh_pg_mart",
    default_args=default_args,
    description="Обновляет витрины anchor_tours_mart после трёх DAG и отправляет метку обновления в Grafana",
    schedule="@daily",
    start_date=datetime(2026, 9, 6),
    end_date=datetime(2026, 12, 24),
    catchup=True,
    max_active_runs=1,
    tags=["dwh", "postgres", "mart", "grafana", "backfill"],
) as dag:
    wait_anchor = ExternalTaskSensor(
        task_id="wait_for_anchor_tours",
        external_dag_id="dag_anchor_tours",
        external_task_id="load_anchor_batch",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        poke_interval=15,
        timeout=3600,
    )
    wait_marts = ExternalTaskSensor(
        task_id="wait_for_marketplace_marts",
        external_dag_id="dag_marketplace_marts",
        external_task_id="load_marts_batch",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        poke_interval=15,
        timeout=3600,
    )
    wait_mongo = ExternalTaskSensor(
        task_id="wait_for_mongo_logs",
        external_dag_id="dag_mongo_logs",
        external_task_id="sync_mongo_logs",
        allowed_states=["success"],
        failed_states=["failed", "skipped"],
        mode="reschedule",
        poke_interval=15,
        timeout=3600,
    )
    t_ddl = PythonOperator(
        task_id="ensure_mart_ddl",
        python_callable=_ensure_mart_ddl,
    )
    t_refresh = PythonOperator(
        task_id="refresh_pg_mart_tables",
        python_callable=_refresh_pg_mart,
    )
    t_grafana = PythonOperator(
        task_id="push_grafana_refresh_annotation",
        python_callable=_notify_grafana_after_dag,
    )

    [wait_anchor, wait_marts, wait_mongo] >> t_ddl >> t_refresh >> t_grafana