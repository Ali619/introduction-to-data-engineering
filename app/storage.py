from __future__ import annotations

import io
import json
from datetime import datetime, timezone
from typing import Any

import boto3
import pandas as pd
from botocore.client import Config
from sqlalchemy import create_engine, text

from app.config import settings


def get_engine():
    return create_engine(settings.sqlalchemy_url, pool_pre_ping=True)


def insert_raw_event(topic: str, event_key: str | None, payload: dict[str, Any]) -> None:
    engine = get_engine()
    sql = text(
        """
        INSERT INTO raw_events(topic, event_key, event_id, event_type, event_ts, payload)
        VALUES (:topic, :event_key, :event_id, :event_type, :event_ts, CAST(:payload AS JSONB))
        ON CONFLICT (event_id) DO NOTHING
        """
    )
    with engine.begin() as conn:
        conn.execute(
            sql,
            {
                "topic": topic,
                "event_key": event_key,
                "event_id": payload["event_id"],
                "event_type": payload["event_type"],
                "event_ts": payload["event_ts"],
                "payload": json.dumps(payload),
            },
        )


def insert_ingestion_error(topic: str | None, error_message: str, raw_payload: str | None) -> None:
    engine = get_engine()
    sql = text(
        """
        INSERT INTO ingestion_errors(topic, error_message, raw_payload)
        VALUES (:topic, :error_message, :raw_payload)
        """
    )
    with engine.begin() as conn:
        conn.execute(sql, {"topic": topic, "error_message": error_message, "raw_payload": raw_payload})


def get_s3_client():
    return boto3.client(
        "s3",
        endpoint_url=settings.minio_endpoint,
        aws_access_key_id=settings.minio_access_key,
        aws_secret_access_key=settings.minio_secret_key,
        config=Config(signature_version="s3v4"),
        region_name="us-east-1",
    )


def ensure_bucket() -> None:
    client = get_s3_client()
    buckets = [b["Name"] for b in client.list_buckets().get("Buckets", [])]
    if settings.datalake_bucket not in buckets:
        client.create_bucket(Bucket=settings.datalake_bucket)


def write_events_to_lake(events: list[dict[str, Any]], layer: str = "bronze") -> str | None:
    if not events:
        return None

    ensure_bucket()
    df = pd.DataFrame(events)
    now = datetime.now(timezone.utc)
    object_key = (
        f"{layer}/raw_events/year={now.year}/month={now.month:02d}/day={now.day:02d}/"
        f"events_{now.strftime('%Y%m%dT%H%M%S%f')}.parquet"
    )
    buffer = io.BytesIO()
    df.to_parquet(buffer, index=False)
    buffer.seek(0)
    get_s3_client().put_object(Bucket=settings.datalake_bucket, Key=object_key, Body=buffer.getvalue())
    return object_key
