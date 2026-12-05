"""Generates data/sales.csv: one year of sample orders, plus a few deliberately
dirty rows (messy text, blank region, bad quantity, missing date, duplicates)
so the Glue ETL job has something to clean."""
import csv
import random
from datetime import date, timedelta
from pathlib import Path

random.seed(42)

OUT_FILE = Path(__file__).with_name("sales.csv")
NUM_ORDERS = 5000
YEAR = 2025

REGIONS = {"North": 0.25, "South": 0.30, "East": 0.15, "West": 0.20, "Central": 0.10}
CHANNELS = {"Online": 0.6, "Store": 0.4}
MONTH_WEIGHTS = [0.8, 0.75, 0.85, 0.9, 0.95, 0.9, 0.95, 1.0, 1.05, 1.15, 1.6, 1.9]  # festive peak in Nov/Dec
# category -> [(product, min price, max price, max quantity per order)]
CATALOG = {
    "Electronics": [("Laptop", 650, 1400, 2), ("Smartphone", 200, 900, 2), ("Headphones", 25, 180, 3), ("Monitor", 120, 450, 2)],
    "Furniture": [("Office Chair", 80, 350, 4), ("Desk", 150, 600, 2), ("Bookshelf", 60, 250, 2)],
    "Clothing": [("T-Shirt", 8, 35, 6), ("Jacket", 40, 160, 3), ("Sneakers", 45, 140, 3)],
    "Grocery": [("Coffee Beans", 9, 25, 10), ("Olive Oil", 7, 20, 10), ("Green Tea", 4, 15, 10)],
    "Sports": [("Yoga Mat", 15, 60, 4), ("Dumbbell Set", 40, 150, 2), ("Bicycle", 250, 900, 1)],
}
COLUMNS = ["order_id", "order_date", "customer_id", "region", "channel", "category", "product", "quantity", "unit_price"]


def pick(weights):
    return random.choices(list(weights), weights=list(weights.values()))[0]


def random_date():
    month = random.choices(range(1, 13), weights=MONTH_WEIGHTS)[0]
    first = date(YEAR, month, 1)
    next_month = date(YEAR + month // 12, month % 12 + 1, 1)
    return first + timedelta(days=random.randrange((next_month - first).days))


def make_order(i):
    category = random.choice(list(CATALOG))
    product, low, high, max_qty = random.choice(CATALOG[category])
    return {
        "order_id": f"ORD-{100001 + i}",
        "order_date": random_date().isoformat(),
        "customer_id": f"C{random.randint(1, 800):04d}",
        "region": pick(REGIONS),
        "channel": pick(CHANNELS),
        "category": category,
        "product": product,
        "quantity": random.randint(1, max_qty),
        "unit_price": round(random.uniform(low, high), 2),
    }


rows = [make_order(i) for i in range(NUM_ORDERS)]

for row in random.sample(rows, 60):
    row["region"] = f"  {row['region'].lower()} "  # fixed by ETL: messy text
for row in random.sample(rows, 40):
    row["region"] = ""  # rejected: missing region
for row in random.sample(rows, 25):
    row["quantity"] = random.choice([0, -1, -2])  # rejected: invalid quantity
for row in random.sample(rows, 15):
    row["order_date"] = ""  # rejected: missing date
rows += [dict(r) for r in random.sample(rows, 50)]  # rejected: duplicate order_id
random.shuffle(rows)

with OUT_FILE.open("w", newline="") as f:
    writer = csv.DictWriter(f, fieldnames=COLUMNS)
    writer.writeheader()
    writer.writerows(rows)

print(f"Wrote {len(rows)} rows to {OUT_FILE}")
