from __future__ import annotations

import json
import logging
import os
import re
from datetime import date, datetime
from typing import Any

from pymongo import ASCENDING, MongoClient

from dwh_common import pg_connection

logger = logging.getLogger("mongo_logs_etl")

SAMPLE_LOG_EVENTS: list[tuple[int, str, str, dict[str, Any]]] = [
    (
        1,
        "2026-12-01 10:00:00.000",
        "restaurant",
        {
            "restaurant_id": 1,
            "name": "Отличная курочка",
            "phone": "5444485",
            "email": "hen@mail.ru",
            "founding_day": "30.04.2014",
            "address": "г. Санкт-Петербург, Невский пр., д. 28",
            "update_time": "2026-12-01 10:00:00",
        },
    ),
    (
        2,
        "2026-12-01 10:05:00.000",
        "clients",
        {
            "client_id": 1,
            "name": "Иванова Инна Ивановна",
            "phone": "5824585",
            "email": "iii@mail.ru",
            "birthday": "30.04.1995",
            "login": "iii",
            "address": {
                "city": "СПб",
                "street": "Московский пр",
                "building": "12",
            },
            "update_time": "2026-12-01 10:05:00",
        },
    ),
    (
        3,
        "2026-12-01 10:15:00.000",
        "orders",
        {
            "restaurant_id": 1,
            "order_id": 11,
            "order_date": "2026-12-01T10:14:00+00:00",
            "client_id": 1,
            "ordered_dish": ["Крылышки BBQ", "Картофель по-деревенски"],
            "payed_by_bonuses": 0,
            "cost": 27,
            "payment": 27,
            "bonus_for_visit": 2,
            "final_status": "closed",
            "update_time": "2026-12-01 10:15:00",
        },
    ),
    (
        4,
        "2026-12-02 12:30:00.000",
        "clients",
        {
            "client_id": 1,
            "name": "Иванова Инна Ивановна",
            "phone": "5824585",
            "email": "inna.ivanova@mail.ru",
            "birthday": "30.04.1995",
            "login": "iii",
            "address": {
                "city": "СПб",
                "street": "Московский пр",
                "building": "45",
            },
            "update_time": "2026-12-02 12:30:00",
        },
    ),
    (
        5,
        "2026-12-02 14:10:00.000",
        "orders",
        {
            "restaurant_id": 1,
            "order_id": 12,
            "order_date": "2026-12-02T14:05:00+00:00",
            "client_id": 1,
            "ordered_dish": ["Комбо-бокс №1"],
            "payed_by_bonuses": 5,
            "cost": 45,
            "payment": 40,
            "bonus_for_visit": 4,
            "final_status": "in_progress",
            "update_time": "2026-12-02 14:10:00",
        },
    ),
    (
        6,
        "2026-12-03 16:00:00.000",
        "orders",
        {
            "restaurant_id": 1,
            "order_id": 12,
            "order_date": "2026-12-02T14:05:00+00:00",
            "client_id": 1,
            "ordered_dish": ["Комбо-бокс №1"],
            "payed_by_bonuses": 5,
            "cost": 45,
            "payment": 40,
            "bonus_for_visit": 4,
            "final_status": "closed",
            "update_time": "2026-12-03 16:00:00",
        },
    ),
]


def _normalize_keys(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {str(k).strip(): _normalize_keys(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_normalize_keys(item) for item in obj]
    return obj


def parse_payload(raw_payload: Any) -> dict[str, Any]:
    if isinstance(raw_payload, dict):
        return _normalize_keys(raw_payload)
    text = str(raw_payload or "").strip()
    if not text:
        return {}
    # Чистим возможные невалидные фрагменты или пробелы внутри чисел вроде "100 000"
    cleaned = re.sub(r'(?<=\d)\s+(?=\d)', "", text)
    cleaned = cleaned.replace("……", "null")
    try:
        parsed = json.loads(cleaned)
        return _normalize_keys(parsed) if isinstance(parsed, dict) else {"raw": parsed}
    except json.JSONDecodeError:
        logger.warning("Could not strict-parse JSON payload, storing raw fallback: %s", text[:200])
        return {"raw_payload": text}


def _parse_ts(val: Any) -> datetime:
    if isinstance(val, datetime):
        return val
    if not val:
        return datetime.min
    s = str(val).strip().replace("Z", "+00:00")
    for fmt in (
            "%Y-%m-%d %H:%M:%S.%f",
            "%Y-%m-%d %H:%M:%S",
            "%d.%m.%Y %H:%M:%S",
            "%Y-%m-%dT%H:%M:%S%z",
            "%Y-%m-%dT%H:%M:%S.%f%z",
    ):
        try:
            dt = datetime.strptime(s, fmt)
            return dt.replace(tzinfo=None) if dt.tzinfo else dt
        except ValueError:
            continue
    try:
        dt = datetime.fromisoformat(s)
        return dt.replace(tzinfo=None) if dt.tzinfo else dt
    except ValueError:
        return datetime.min


def ensure_logs_table_and_seed() -> None:
    with pg_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                CREATE SCHEMA IF NOT EXISTS etl_meta;
                CREATE TABLE IF NOT EXISTS etl_meta.change_logs (
                    log_id BIGINT PRIMARY KEY,
                    event_ts TIMESTAMP NOT NULL,
                    entity_name TEXT NOT NULL,
                    payload_json TEXT NOT NULL,
                    loaddate DATE NOT NULL,
                    processed_at TIMESTAMPTZ
                );
                CREATE OR REPLACE VIEW public.logs AS
                SELECT log_id AS id, event_ts, entity_name, payload_json, loaddate, processed_at
                FROM etl_meta.change_logs;
                """
            )
            cur.execute("SELECT COUNT(*) FROM etl_meta.change_logs;")
            cnt = cur.fetchone()[0]
            if cnt == 0:
                for log_id, ts_str, entity, payload in SAMPLE_LOG_EVENTS:
                    ev_dt = _parse_ts(ts_str)
                    cur.execute(
                        """
                        INSERT INTO etl_meta.change_logs (
                            log_id, event_ts, entity_name, payload_json, loaddate
                        )
                        VALUES (%s, %s, %s, %s, %s)
                        ON CONFLICT (log_id) DO NOTHING;
                        """,
                        (
                            log_id,
                            ev_dt,
                            entity,
                            json.dumps(payload, ensure_ascii=False),
                            ev_dt.date(),
                        ),
                    )


def get_mongo_client() -> MongoClient:
    uri = os.environ.get("MONGO_URI", "mongodb://mongo_user:mongo_pass@mongo:27017/?authSource=admin")
    return MongoClient(uri, serverSelectionTimeoutMS=5000)


def ensure_mongo_collections(db: Any) -> None:
    for col_name in ("restaurant", "clients", "orders"):
        if col_name not in db.list_collection_names():
            db.create_collection(col_name)

    db["restaurant"].create_index([("restaurant_id", ASCENDING)], unique=True, sparse=True)
    db["restaurant"].create_index([("name", ASCENDING)], unique=True, sparse=True)
    db["clients"].create_index([("client_id", ASCENDING)], unique=True, sparse=True)
    db["orders"].create_index([("order_id", ASCENDING)], unique=True, sparse=True)


def _upsert_if_newer(
        collection: Any,
        filter_doc: dict[str, Any],
        doc_body: dict[str, Any],
        event_ts: datetime,
) -> int:
    existing = collection.find_one(filter_doc)
    incoming_upd = _parse_ts(doc_body.get("update_time")) or event_ts
    if existing:
        existing_upd = _parse_ts(existing.get("update_time")) or _parse_ts(existing.get("_last_event_ts"))
        if existing_upd > incoming_upd:
            return 0

    doc_body["_last_event_ts"] = event_ts.isoformat()
    res = collection.update_one(filter_doc, {"$set": doc_body}, upsert=True)
    return 1 if (res.upserted_id is not None or res.modified_count > 0) else 0


def sync_logs_to_mongo(loaddate: date) -> tuple[int, int]:
    """Читает логи за loaddate и обновляет коллекции restaurant, clients, orders в MongoDB."""
    ensure_logs_table_and_seed()

    with pg_connection(autocommit=False) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT log_id, event_ts, entity_name, payload_json
                FROM etl_meta.change_logs
                WHERE loaddate = %s
                ORDER BY event_ts ASC, log_id ASC;
                """,
                (loaddate,),
            )
            rows = cur.fetchall()

    if not rows:
        return 0, 0

    client = get_mongo_client()
    try:
        db_name = os.environ.get("MONGO_DB", "dwh_logs_db")
        db = client[db_name]
        ensure_mongo_collections(db)

        upserted_total = 0
        processed_log_ids: list[int] = []

        for log_id, event_ts, entity_name, payload_json in rows:
            ev_dt = event_ts if isinstance(event_ts, datetime) else _parse_ts(event_ts)
            entity = str(entity_name).strip().lower()
            data = parse_payload(payload_json)
            data.setdefault("update_time", ev_dt.strftime("%Y-%m-%d %H:%M:%S"))

            if entity in ("restaurant", "restaurants"):
                filter_q = (
                    {"restaurant_id": data["restaurant_id"]}
                    if data.get("restaurant_id") is not None
                    else {"name": data.get("name")}
                )
                doc = {
                    "restaurant_id": data.get("restaurant_id", 1),
                    "name": data.get("name"),
                    "phone": data.get("phone"),
                    "email": data.get("email"),
                    "founding_day": data.get("founding_day"),
                    "address": data.get("address"),
                    "update_time": data.get("update_time"),
                }
                upserted_total += _upsert_if_newer(db["restaurant"], filter_q, doc, ev_dt)
                processed_log_ids.append(int(log_id))

            elif entity in ("clients", "client"):
                if data.get("client_id") is None:
                    continue
                addr = data.get("address") if isinstance(data.get("address"), dict) else {}
                doc = {
                    "client_id": int(data["client_id"]),
                    "name": data.get("name"),
                    "phone": data.get("phone"),
                    "email": data.get("email"),
                    "birthday": data.get("birthday"),
                    "login": data.get("login"),
                    "address": {
                        "city": addr.get("city"),
                        "street": addr.get("street"),
                        "building": addr.get("building"),
                    }
                    if addr
                    else data.get("address"),
                    "update_time": data.get("update_time"),
                }
                upserted_total += _upsert_if_newer(db["clients"], {"client_id": int(data["client_id"])}, doc, ev_dt)
                processed_log_ids.append(int(log_id))

            elif entity in ("orders", "order"):
                if data.get("order_id") is None:
                    continue
                doc = {
                    "order_id": int(data["order_id"]),
                    "restaurant_id": data.get("restaurant_id"),
                    "order_date": data.get("order_date"),
                    "client_id": data.get("client_id"),
                    "ordered_dish": data.get("ordered_dish", []),
                    "payed_by_bonuses": data.get("payed_by_bonuses", 0),
                    "cost": data.get("cost"),
                    "payment": data.get("payment"),
                    "bonus_for_visit": data.get("bonus_for_visit", 0),
                    "final_status": data.get("final_status"),
                    "update_time": data.get("update_time"),
                }
                upserted_total += _upsert_if_newer(db["orders"], {"order_id": int(data["order_id"])}, doc, ev_dt)
                processed_log_ids.append(int(log_id))

            else:
                logger.info("Skipping non-collection entity=%s log_id=%s", entity, log_id)
                processed_log_ids.append(int(log_id))

        if processed_log_ids:
            with pg_connection(autocommit=False) as conn:
                with conn.cursor() as cur:
                    cur.execute(
                        """
                        UPDATE etl_meta.change_logs
                        SET processed_at = COALESCE(processed_at, NOW())
                        WHERE log_id = ANY(%s);
                        """,
                        (processed_log_ids,),
                    )

        return upserted_total, 0
    finally:
        client.close()


if __name__ == "__main__":
    default_d = datetime.strptime(os.environ.get("DEFAULT_LOADDATE", "2026-12-01"), "%Y-%m-%d").date()
    ins, cl = sync_logs_to_mongo(default_d)
    print(f"Synced loaddate={default_d}: upserted={ins}, closed={cl}")
