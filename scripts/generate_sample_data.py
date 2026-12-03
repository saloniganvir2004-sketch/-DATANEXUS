"""Deterministic realistic multi-source sample dataset generator for DATANEXUS."""

import json
import random
from datetime import UTC, datetime, timedelta

import pandas as pd
from faker import Faker

from datanexus.core.config import get_settings


def generate_all_samples(*, seed: int = 42) -> dict[str, int]:
    """Generate deterministic CSV and JSON sample datasets in data/raw_samples/."""
    settings = get_settings()
    out_dir = settings.raw_samples_path
    out_dir.mkdir(parents=True, exist_ok=True)

    rng = random.Random(seed)
    fake = Faker()
    fake.seed_instance(seed)

    regions = ["apac-jp", "apac-sg", "us-east", "eu-central"]
    segments = ["Enterprise", "Mid-Market", "Growth", "Startup"]
    categories = [
        "Cloud Hardware",
        "Industrial IoT",
        "Analytics SaaS",
        "Networking",
        "Storage Systems",
    ]
    statuses = [
        "completed",
        "completed",
        "completed",
        "shipped",
        "pending",
        "cancelled",
    ]

    # 1. Customers CSV (500 rows)
    customers = []
    for idx in range(1, 501):
        customers.append(
            {
                "customer_id": f"CUST-{1000 + idx}",
                "customer_name": fake.company(),
                "email": fake.company_email(),
                "region": rng.choice(regions),
                "segment": rng.choice(segments),
                "signup_date": (
                    datetime(2025, 1, 1, tzinfo=UTC)
                    + timedelta(days=rng.randint(0, 600))
                ).strftime("%Y-%m-%d"),
            }
        )
    pd.DataFrame(customers).to_csv(out_dir / "customers.csv", index=False)

    # 2. Products JSON (120 rows)
    products = []
    for idx in range(1, 121):
        cat = rng.choice(categories)
        products.append(
            {
                "product_id": f"PROD-{200 + idx}",
                "product_name": f"{cat.split()[0]} Node X{idx}",
                "category": cat,
                "list_price": round(rng.uniform(49.0, 4200.0), 2),
                "supplier_tier": rng.choice(["Tier-1", "Tier-2"]),
            }
        )
    (out_dir / "products.json").write_text(
        json.dumps(products, indent=2), encoding="utf-8"
    )

    # 3. Orders Batch CSV (5,000 rows spanning 14 days, with ~2.5% real DQ anomalies)
    base_ts = datetime(2026, 11, 10, 0, 0, 0, tzinfo=UTC)
    orders = []
    for idx in range(1, 5001):
        ts = base_ts + timedelta(minutes=rng.randint(0, 14 * 24 * 60))
        cust_id = f"CUST-{1000 + rng.randint(1, 500)}"
        prod = rng.choice(products)
        qty = rng.randint(1, 12)
        unit_price = prod["list_price"]
        status = rng.choice(statuses)
        order_id = f"ORD-{100000 + idx}"

        # Inject controlled data quality anomalies for realistic validation & DLQ testing
        if idx % 125 == 0:
            qty = -2  # range violation
        elif idx % 160 == 0:
            status = "corrupted_status"  # enum violation
        elif idx % 200 == 0:
            cust_id = "CUST-99999"  # referential integrity violation
        elif idx % 250 == 0:
            order_id = "ORD-100001"  # duplicate order_id

        orders.append(
            {
                "order_id": order_id,
                "customer_id": cust_id,
                "product_id": prod["product_id"],
                "quantity": qty,
                "unit_price": unit_price,
                "currency": "usd",
                "status": f" {status} ",
                "order_timestamp": ts.isoformat(),
            }
        )
    pd.DataFrame(orders).to_csv(out_dir / "orders_batch.csv", index=False)

    # 4. Orders Incremental V2 JSON (750 newer rows + schema evolution column `sales_channel`)
    inc_base_ts = datetime(2026, 11, 25, 0, 0, 0, tzinfo=UTC)
    inc_orders = []
    for idx in range(1, 751):
        ts = inc_base_ts + timedelta(minutes=idx * 4)
        prod = rng.choice(products)
        inc_orders.append(
            {
                "order_id": f"ORD-{200000 + idx}",
                "customer_id": f"CUST-{1000 + rng.randint(1, 500)}",
                "product_id": prod["product_id"],
                "quantity": rng.randint(1, 8),
                "unit_price": prod["list_price"],
                "currency": "USD",
                "status": rng.choice(["completed", "shipped", "pending"]),
                "order_timestamp": ts.isoformat(),
                "sales_channel": rng.choice(
                    ["direct_enterprise", "partner_jp", "self_serve"]
                ),
            }
        )
    (out_dir / "orders_incremental_v2.json").write_text(
        json.dumps(inc_orders, indent=2), encoding="utf-8"
    )

    return {
        "customers": len(customers),
        "products": len(products),
        "orders_batch": len(orders),
        "orders_incremental_v2": len(inc_orders),
    }


if __name__ == "__main__":
    counts = generate_all_samples()
    print("Generated sample datasets:", counts)
