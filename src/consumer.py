"""Read company events from Kafka, score them and save them as Parquet files."""
import csv
import json
import time
from datetime import date, datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from confluent_kafka import Consumer

TOPIC = "company-changes"
OUT_DIR = Path("data/events")
ALERTS_FILE = Path("data/alerts.csv")
BATCH_SIZE = 500
BATCH_SECONDS = 30

# same rules as the batch project, using the stream's status codes
SERIOUS_STATUSES = {"liquidation", "administration", "receivership",
                    "voluntary-arrangement", "insolvency-proceedings"}
CLOSED_STATUSES = {"dissolved", "converted-closed", "closed", "removed"}

# fixed types, so every file matches even when a column is empty in a batch
SCHEMA = pa.schema([
    ("company_number", pa.string()), ("company_name", pa.string()),
    ("company_status", pa.string()), ("company_status_detail", pa.string()),
    ("company_type", pa.string()), ("jurisdiction", pa.string()),
    ("date_of_creation", pa.date32()), ("locality", pa.string()),
    ("postcode", pa.string()), ("sic_code", pa.string()),
    ("accounts_overdue", pa.bool_()), ("last_accounts_type", pa.string()),
    ("has_insolvency_history", pa.bool_()), ("age_years", pa.float64()),
    ("risk_score", pa.int32()), ("risk_band", pa.string()),
    ("etag", pa.string()), ("event_type", pa.string()),
    ("timepoint", pa.int64()), ("published_at", pa.timestamp("us")),
    ("kafka_partition", pa.int32()), ("kafka_offset", pa.int64()),
])


def to_date(value):
    return date.fromisoformat(value) if value else None


def flatten(event, partition, offset):
    d = event["data"]
    accounts = d.get("accounts", {})
    address = d.get("registered_office_address", {})
    published = datetime.fromisoformat(event["event"]["published_at"])
    created = to_date(d.get("date_of_creation"))
    status = d.get("company_status")
    detail = d.get("company_status_detail")
    overdue = bool(accounts.get("overdue"))
    dormant = accounts.get("last_accounts", {}).get("type") == "dormant"
    age_years = round((published.date() - created).days / 365.25, 1) if created else None

    if status in SERIOUS_STATUSES:
        status_points = 60
    elif detail == "active-proposal-to-strike-off":
        status_points = 30
    else:
        status_points = 0
    score = status_points + 25 * overdue + 10 * (age_years is not None and age_years < 2) + 5 * dormant

    if status in CLOSED_STATUSES:
        band = "Closed"
    elif score >= 50:
        band = "High"
    elif score >= 25:
        band = "Medium"
    else:
        band = "Low"

    sic_codes = d.get("sic_codes") or [None]
    return {
        "company_number": event["resource_id"],
        "company_name": d.get("company_name"),
        "company_status": status,
        "company_status_detail": detail,
        "company_type": d.get("type"),
        "jurisdiction": d.get("jurisdiction"),
        "date_of_creation": created,
        "locality": address.get("locality"),
        "postcode": address.get("postal_code"),
        "sic_code": sic_codes[0],
        "accounts_overdue": overdue,
        "last_accounts_type": accounts.get("last_accounts", {}).get("type"),
        "has_insolvency_history": bool(d.get("has_insolvency_history")),
        "age_years": age_years,
        "risk_score": score,
        "risk_band": band,
        "etag": d.get("etag"),
        "event_type": event["event"]["type"],
        "timepoint": event["event"]["timepoint"],
        "published_at": published,
        "kafka_partition": partition,
        "kafka_offset": offset,
    }


def write_alerts(rows):
    new_file = not ALERTS_FILE.exists()
    with ALERTS_FILE.open("a", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        if new_file:
            writer.writerow(["published_at", "company_number", "company_name", "company_status", "risk_score"])
        for r in rows:
            writer.writerow([r["published_at"], r["company_number"], r["company_name"], r["company_status"], r["risk_score"]])
            print(f"ALERT  {r['company_number']}  {r['company_name']}  is in {r['company_status']}")


def save_batch(rows):
    # the stream can send the same change more than once, keep one row per etag
    unique = list({r["etag"]: r for r in rows}.values())
    OUT_DIR.mkdir(parents=True, exist_ok=True)
    name = datetime.now(timezone.utc).strftime("events_%Y%m%d_%H%M%S_%f.parquet")
    pq.write_table(pa.Table.from_pylist(unique, schema=SCHEMA), OUT_DIR / name)
    write_alerts([r for r in unique if r["company_status"] in SERIOUS_STATUSES])
    print(f"Saved {len(unique)} events to {name} ({len(rows) - len(unique)} duplicates dropped)")


def main():
    consumer = Consumer({
        "bootstrap.servers": "localhost:9092",
        "group.id": "ucr-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([TOPIC])
    rows = []
    batch_started = time.monotonic()
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is not None:
                if msg.error():
                    print(f"Kafka error: {msg.error()}")
                    continue
                if not rows:
                    batch_started = time.monotonic()
                rows.append(flatten(json.loads(msg.value()), msg.partition(), msg.offset()))
            if rows and (len(rows) >= BATCH_SIZE or time.monotonic() - batch_started > BATCH_SECONDS):
                save_batch(rows)
                # offsets are committed only after the file is written, so nothing is lost on a crash
                consumer.commit(asynchronous=False)
                rows = []
    except KeyboardInterrupt:
        if rows:
            save_batch(rows)
            consumer.commit(asynchronous=False)
        print("Stopped")
    finally:
        consumer.close()


if __name__ == "__main__":
    main()