"""
Run after the warehouse is built:
    docker compose run --rm consumer python notebooks/01_pandas_exercise.py
"""

import duckdb
import pandas as pd

WAREHOUSE_PATH = "/warehouse/analytics.duckdb"

con = duckdb.connect(WAREHOUSE_PATH, read_only=True)
invoices = con.execute("SELECT * FROM fact_invoice").fetchdf()
persons = con.execute("SELECT * FROM dim_person").fetchdf()

print("1) Load data into pandas")
print(invoices.head())

print("\n2) Clean/convert timestamps")
invoices["created_at"] = pd.to_datetime(invoices["created_at"])
print(invoices.dtypes)

print("\n3) KPIs")
print({
    "invoice_count": invoices["invoice_id"].nunique(),
    "total_revenue": round(invoices["total"].sum(), 2),
    "avg_invoice": round(invoices["total"].mean(), 2),
})

print("\n4) Join fact and dimension")
enriched = invoices.merge(persons, on="person_id", how="left")
print(enriched[["invoice_id", "full_name", "country", "status", "total"]].head())

print("\n5) Group by country")
print(
    enriched.groupby("country", as_index=False)
    .agg(invoice_count=("invoice_id", "nunique"), revenue=("total", "sum"))
    .sort_values("revenue", ascending=False)
    .head(10)
)
