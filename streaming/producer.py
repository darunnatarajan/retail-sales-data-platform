"""Simulates a live order feed (website + store tills) by sending JSON order
events to Kinesis Data Streams. About 1 in 25 events is deliberately invalid
so you can watch the stream processor reject it.

Usage:  python streaming/producer.py --rate 5 --duration 180
"""
import argparse
import json
import random
import time
import uuid
from datetime import datetime, timezone

import boto3

STREAM_NAME = "orders-stream"
REGIONS = {"North": 0.25, "South": 0.30, "East": 0.15, "West": 0.20, "Central": 0.10}
CHANNELS = ["Online", "Store"]
# category -> [(product, min price, max price, max quantity per order)]
CATALOG = {
    "Electronics": [("Laptop", 650, 1400, 2), ("Smartphone", 200, 900, 2), ("Headphones", 25, 180, 3)],
    "Furniture": [("Office Chair", 80, 350, 4), ("Desk", 150, 600, 2)],
    "Clothing": [("T-Shirt", 8, 35, 6), ("Jacket", 40, 160, 3)],
    "Grocery": [("Coffee Beans", 9, 25, 10), ("Green Tea", 4, 15, 10)],
    "Sports": [("Yoga Mat", 15, 60, 4), ("Bicycle", 250, 900, 1)],
}


def make_event():
    category = random.choice(list(CATALOG))
    product, low, high, max_qty = random.choice(CATALOG[category])
    event = {
        "order_id": f"WEB-{uuid.uuid4().hex[:10].upper()}",
        "event_time": datetime.now(timezone.utc).isoformat(timespec="milliseconds").replace("+00:00", "Z"),
        "customer_id": f"C{random.randint(1, 800):04d}",
        "region": random.choices(list(REGIONS), weights=list(REGIONS.values()))[0],
        "channel": random.choice(CHANNELS),
        "category": category,
        "product": product,
        "quantity": random.randint(1, max_qty),
        "unit_price": round(random.uniform(low, high), 2),
    }
    if random.random() < 0.04:
        broken_field = random.choice(["region", "quantity", "unit_price"])
        event[broken_field] = "" if broken_field == "region" else -1
    return event


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rate", type=int, default=5, help="events per second (default 5)")
    parser.add_argument("--duration", type=int, default=120, help="seconds to run (default 120)")
    parser.add_argument("--region", default="us-east-1")
    args = parser.parse_args()

    kinesis = boto3.client("kinesis", region_name=args.region)
    sent, deadline = 0, time.time() + args.duration
    print(f"Sending ~{args.rate} events/sec to {STREAM_NAME} for {args.duration}s (Ctrl+C to stop)")

    while time.time() < deadline:
        events = [make_event() for _ in range(args.rate)]
        response = kinesis.put_records(
            StreamName=STREAM_NAME,
            # The partition key decides the shard: all events for one customer stay in order
            Records=[{"Data": json.dumps(e).encode(), "PartitionKey": e["customer_id"]} for e in events],
        )
        sent += len(events) - response["FailedRecordCount"]
        last = events[-1]
        print(f"sent {sent:>5} | last: {last['order_id']} {last['product']} x{last['quantity']} @ {last['unit_price']}")
        time.sleep(1)

    print(f"Done. {sent} events sent.")


if __name__ == "__main__":
    main()
