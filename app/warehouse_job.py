from __future__ import annotations

from datetime import datetime, timezone
import io
import json
import os
from typing import Any

import duckdb
import pandas as pd

from app.config import settings
from app.storage import get_engine, get_s3_client, ensure_bucket

PERSON_COLUMNS = ["person_id", "full_name", "email", "country", "city", "signup_ts"]
INVOICE_COLUMNS = ["invoice_id", "person_id", "created_at", "status", "currency", "subtotal", "tax", "total"]
LINE_COLUMNS = ["invoice_id", "line_number", "sku", "title", "quantity", "unit_price", "line_total"]


def to_dict(payload: Any) -> dict[str, Any]:
    if isinstance(payload, dict):
        return payload
    if isinstance(payload, str):
        return json.loads(payload)
    raise TypeError(f"Unsupported payload type: {type(payload)!r}")


def read_raw_events() -> pd.DataFrame:
    query = """
    SELECT topic, event_key, event_id, event_type, event_ts, payload, inserted_at
    FROM raw_events
    ORDER BY event_ts
    """
    engine = get_engine()
    return pd.read_sql(query, engine)


def normalize_persons(raw: pd.DataFrame) -> pd.DataFrame:
    rows = [to_dict(payload) for payload in raw.loc[raw["event_type"] == "person_created", "payload"]]
    if not rows:
        return pd.DataFrame(columns=PERSON_COLUMNS)
    df = pd.json_normalize(rows)
    for col in PERSON_COLUMNS:
        if col not in df.columns:
            df[col] = None
    return df[PERSON_COLUMNS].drop_duplicates("person_id")


def normalize_invoices(raw: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    invoice_rows: list[dict[str, Any]] = []
    line_rows: list[dict[str, Any]] = []

    for raw_payload in raw.loc[raw["event_type"] == "invoice_created", "payload"]:
        payload = to_dict(raw_payload)
        invoice_rows.append(
            {
                "invoice_id": payload["invoice_id"],
                "person_id": payload["person_id"],
                "created_at": payload["created_at"],
                "status": payload["status"],
                "currency": payload["currency"],
                "subtotal": payload["subtotal"],
                "tax": payload["tax"],
                "total": payload["total"],
            }
        )
        for idx, line in enumerate(payload.get("lines", []), start=1):
            line_rows.append(
                {
                    "invoice_id": payload["invoice_id"],
                    "line_number": idx,
                    "sku": line["sku"],
                    "title": line["title"],
                    "quantity": line["quantity"],
                    "unit_price": line["unit_price"],
                    "line_total": line["line_total"],
                }
            )

    invoices = pd.DataFrame(invoice_rows, columns=INVOICE_COLUMNS)
    lines = pd.DataFrame(line_rows, columns=LINE_COLUMNS)
    return invoices, lines


def build_marts(persons: pd.DataFrame, invoices: pd.DataFrame) -> tuple[pd.DataFrame, pd.DataFrame]:
    if invoices.empty:
        sales_by_status = pd.DataFrame(columns=["status", "invoice_count", "revenue"])
        sales_by_country = pd.DataFrame(columns=["country", "invoice_count", "revenue"])
        return sales_by_status, sales_by_country

    sales_by_status = (
        invoices.groupby("status", as_index=False)
        .agg(invoice_count=("invoice_id", "nunique"), revenue=("total", "sum"))
        .sort_values("revenue", ascending=False)
    )

    if persons.empty:
        enriched = invoices.assign(country="unknown")
    else:
        enriched = invoices.merge(persons[["person_id", "country"]], on="person_id", how="left")
        enriched["country"] = enriched["country"].fillna("unknown")

    sales_by_country = (
        enriched.groupby("country", as_index=False)
        .agg(invoice_count=("invoice_id", "nunique"), revenue=("total", "sum"))
        .sort_values("revenue", ascending=False)
    )
    return sales_by_status, sales_by_country


def write_duckdb(tables: dict[str, pd.DataFrame]) -> None:
    os.makedirs(os.path.dirname(settings.warehouse_path), exist_ok=True)
    with duckdb.connect(settings.warehouse_path) as con:
        for table_name, df in tables.items():
            con.register("df_view", df)
            con.execute(f"CREATE OR REPLACE TABLE {table_name} AS SELECT * FROM df_view")
            con.unregister("df_view")


def write_gold_to_lake(tables: dict[str, pd.DataFrame]) -> None:
    ensure_bucket()
    client = get_s3_client()
    now = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S")
    for table_name, df in tables.items():
        buffer = io.BytesIO()
        df.to_parquet(buffer, index=False)
        buffer.seek(0)
        key = f"gold/{table_name}/snapshot_ts={now}/{table_name}.parquet"
        client.put_object(Bucket=settings.datalake_bucket, Key=key, Body=buffer.getvalue())
        print(f"Wrote gold table to s3://{settings.datalake_bucket}/{key}")


def main() -> None:
    raw = read_raw_events()
    print(f"Read {len(raw)} raw events from Postgres")

    persons = normalize_persons(raw)
    invoices, invoice_lines = normalize_invoices(raw)
    sales_by_status, sales_by_country = build_marts(persons, invoices)

    tables = {
        "dim_person": persons,
        "fact_invoice": invoices,
        "fact_invoice_line": invoice_lines,
        "mart_sales_by_status": sales_by_status,
        "mart_sales_by_country": sales_by_country,
    }
    write_duckdb(tables)
    write_gold_to_lake(tables)

    print(f"Warehouse updated: {settings.warehouse_path}")
    for name, df in tables.items():
        print(f"{name}: {len(df)} rows")


if __name__ == "__main__":
    main()
