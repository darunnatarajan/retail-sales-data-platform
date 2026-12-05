"""Stream processor: Kinesis Data Streams -> Lambda -> Firehose (-> S3).

For each batch of order events read from Kinesis:
  1. decode and validate every event (invalid events are counted and skipped)
  2. enrich valid events: total_amount, is_high_value, latency_ms
  3. send them to Firehose, which buffers them into files under s3://.../stream/orders/
  4. publish an SNS alert for every high-value order
  5. log one CloudWatch Embedded Metric Format line (becomes custom metrics)
"""
import base64
import json
import os
from datetime import datetime, timezone

import boto3

firehose = boto3.client("firehose")
sns = boto3.client("sns")

DELIVERY_STREAM = os.environ["DELIVERY_STREAM"]
ALERT_TOPIC_ARN = os.environ["ALERT_TOPIC_ARN"]
HIGH_VALUE_THRESHOLD = float(os.environ.get("HIGH_VALUE_THRESHOLD", "2500"))
REQUIRED_FIELDS = ("order_id", "event_time", "customer_id", "region", "channel", "category", "product", "quantity", "unit_price")
FIREHOSE_BATCH_LIMIT = 500


def transform(order, processed_at):
    """Returns the cleaned, enriched order, or raises ValueError if the event is invalid."""
    missing = [field for field in REQUIRED_FIELDS if order.get(field) in (None, "")]
    if missing:
        raise ValueError(f"missing fields: {', '.join(missing)}")

    quantity, unit_price = int(order["quantity"]), float(order["unit_price"])
    if quantity <= 0 or unit_price <= 0:
        raise ValueError("quantity and unit_price must be positive")

    event_time = datetime.fromisoformat(order["event_time"].replace("Z", "+00:00"))
    total_amount = round(quantity * unit_price, 2)
    return {
        "order_id": order["order_id"],
        "event_ts": event_time.astimezone(timezone.utc).strftime("%Y-%m-%d %H:%M:%S"),
        "customer_id": order["customer_id"],
        "region": order["region"].strip().title(),
        "channel": order["channel"].strip().title(),
        "category": order["category"].strip(),
        "product": order["product"].strip(),
        "quantity": quantity,
        "unit_price": unit_price,
        "total_amount": total_amount,
        "is_high_value": total_amount >= HIGH_VALUE_THRESHOLD,
        "latency_ms": int((processed_at - event_time).total_seconds() * 1000),
    }


def handler(event, context):
    processed_at = datetime.now(timezone.utc)
    valid, rejected = [], 0

    for record in event["Records"]:
        try:
            order = json.loads(base64.b64decode(record["kinesis"]["data"]))
            valid.append(transform(order, processed_at))
        except (ValueError, TypeError, KeyError, AttributeError) as err:
            rejected += 1
            print(json.dumps({"rejected": record["kinesis"]["sequenceNumber"], "reason": str(err)}))

    for start in range(0, len(valid), FIREHOSE_BATCH_LIMIT):
        batch = valid[start:start + FIREHOSE_BATCH_LIMIT]
        response = firehose.put_record_batch(
            DeliveryStreamName=DELIVERY_STREAM,
            Records=[{"Data": (json.dumps(order) + "\n").encode()} for order in batch],
        )
        if response["FailedPutCount"]:
            # Raising makes Lambda retry this Kinesis batch, so no event is lost (at-least-once delivery)
            raise RuntimeError(f"Firehose rejected {response['FailedPutCount']} records")

    for order in valid:
        if order["is_high_value"]:
            sns.publish(
                TopicArn=ALERT_TOPIC_ARN,
                Subject=f"High-value order {order['order_id']}",
                Message=json.dumps(order, indent=2),
            )

    revenue = round(sum(order["total_amount"] for order in valid), 2)
    print(json.dumps({
        "_aws": {
            "Timestamp": int(processed_at.timestamp() * 1000),
            "CloudWatchMetrics": [{
                "Namespace": "DataEnggDemo/Orders",
                "Dimensions": [["Pipeline"]],
                "Metrics": [
                    {"Name": "ValidOrders", "Unit": "Count"},
                    {"Name": "RejectedOrders", "Unit": "Count"},
                    {"Name": "Revenue", "Unit": "None"},
                ],
            }],
        },
        "Pipeline": "orders-stream",
        "ValidOrders": len(valid),
        "RejectedOrders": rejected,
        "Revenue": revenue,
    }))
    return {"valid": len(valid), "rejected": rejected, "revenue": revenue}
