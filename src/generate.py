"""Create reproducible, fictional e-commerce order-line records."""
import argparse
import csv
import random
from datetime import date, timedelta
from pathlib import Path

FIELDS = ["raw_row_id", "order_id", "order_date", "customer_id", "product_id",
          "region", "quantity", "unit_price_cents", "discount_bps", "status"]
REGIONS = ["Northeast", "Southeast", "Midwest", "West"]
STATUSES = ["completed", "cancelled", "refunded"]

def generate(path, rows=100_000, seed=42):
    if rows < 1000 or rows % 100:
        raise ValueError("rows must be a multiple of 100 and >= 1000")
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    rng = random.Random(seed)
    bad = rows // 100
    unique = rows - bad
    duplicates = []
    with path.open("w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=FIELDS)
        writer.writeheader()
        for i in range(unique):
            product = rng.randrange(1, 501)
            record = dict(raw_row_id=i+1, order_id=f"O{i+1:08}",
                order_date=(date(2025,1,1)+timedelta(days=rng.randrange(365))).isoformat(),
                customer_id=f"C{rng.randrange(1,10001):05}", product_id=f"P{product:04}",
                region=rng.choice(REGIONS), quantity=rng.randrange(1,6),
                unit_price_cents=500+product*25, discount_bps=rng.choice([0,0,500,1000,1500]),
                status=rng.choices(STATUSES, [90,6,4])[0])
            if i < bad:
                field, value = [("customer_id",""), ("quantity",-1),
                                ("unit_price_cents",-100), ("status","unknown")][i % 4]
                record[field] = value
            if bad <= i < 2*bad:
                duplicates.append(record.copy())
            writer.writerow(record)
        for j, record in enumerate(duplicates):
            writer.writerow({**record, "raw_row_id": unique+j+1})
    return path

if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--output", default="data/raw/orders.csv")
    p.add_argument("--rows", type=int, default=100_000)
    p.add_argument("--seed", type=int, default=42)
    a = p.parse_args()
    print(generate(a.output, a.rows, a.seed))
