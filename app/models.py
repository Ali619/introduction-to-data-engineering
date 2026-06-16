from __future__ import annotations

from datetime import datetime, timezone
from decimal import Decimal
from typing import Any
from uuid import uuid4
import random

from faker import Faker

fake = Faker()

CURRENCIES = ["USD", "EUR", "TRY", "GBP"]
INVOICE_STATUSES = ["draft", "paid", "overdue", "void"]
PRODUCTS = [
    ("SKU-101", "Keyboard", Decimal("39.90")),
    ("SKU-102", "Mouse", Decimal("19.90")),
    ("SKU-103", "Monitor", Decimal("179.00")),
    ("SKU-104", "USB-C Cable", Decimal("9.50")),
    ("SKU-105", "Laptop Stand", Decimal("29.90")),
    ("SKU-106", "Webcam", Decimal("59.00")),
]


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


def make_person() -> dict[str, Any]:
    profile = fake.simple_profile()
    person_id = str(uuid4())
    return {
        "event_id": str(uuid4()),
        "event_type": "person_created",
        "event_ts": utc_now_iso(),
        "person_id": person_id,
        "full_name": profile["name"],
        "email": profile["mail"],
        "country": fake.country(),
        "city": fake.city(),
        "signup_ts": utc_now_iso(),
    }


def make_invoice(person_id: str) -> dict[str, Any]:
    line_count = random.randint(1, 4)
    lines = []
    total = Decimal("0")

    for _ in range(line_count):
        sku, title, unit_price = random.choice(PRODUCTS)
        qty = random.randint(1, 3)
        amount = unit_price * qty
        total += amount
        lines.append(
            {
                "sku": sku,
                "title": title,
                "quantity": qty,
                "unit_price": float(unit_price),
                "line_total": float(amount),
            }
        )

    tax = (total * Decimal("0.18")).quantize(Decimal("0.01"))
    grand_total = (total + tax).quantize(Decimal("0.01"))

    return {
        "event_id": str(uuid4()),
        "event_type": "invoice_created",
        "event_ts": utc_now_iso(),
        "invoice_id": str(uuid4()),
        "person_id": person_id,
        "currency": random.choice(CURRENCIES),
        "status": random.choices(INVOICE_STATUSES, weights=[1, 7, 2, 1])[0],
        "subtotal": float(total),
        "tax": float(tax),
        "total": float(grand_total),
        "lines": lines,
        "created_at": utc_now_iso(),
    }
