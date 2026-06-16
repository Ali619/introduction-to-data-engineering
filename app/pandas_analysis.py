from __future__ import annotations

import duckdb
import pandas as pd

from app.config import settings


def main() -> None:
    con = duckdb.connect(settings.warehouse_path, read_only=True)

    invoices = con.execute("SELECT * FROM fact_invoice").fetchdf()
    persons = con.execute("SELECT * FROM dim_person").fetchdf()
    sales_by_country = con.execute("SELECT * FROM mart_sales_by_country ORDER BY revenue DESC LIMIT 10").fetchdf()

    print("Invoices sample:")
    print(invoices.head())

    print("\nPersons sample:")
    print(persons.head())

    print("\nTop countries by revenue:")
    print(sales_by_country)

    if not invoices.empty:
        print("\nPandas KPI examples:")
        print("Total revenue:", invoices["total"].sum())
        print("Average invoice:", invoices["total"].mean())
        print("Invoices by status:")
        print(invoices.groupby("status")["invoice_id"].nunique().sort_values(ascending=False))


if __name__ == "__main__":
    main()
