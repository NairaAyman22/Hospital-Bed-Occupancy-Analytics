"""Generate periodic, complete snapshots of hospital bed status for Kafka."""
import argparse
import json
import random
import sys
import time
import uuid
from datetime import datetime


DEFAULT_CAPACITY = {"ICU": 12, "ER": 20, "SURGERY": 30}


def build_snapshot(capacity=DEFAULT_CAPACITY, occupied_rates=None, seed=42,
                   timestamp=None):
    """Return one record per bed; every snapshot describes the full inventory."""
    rng = random.Random(seed)
    occupied_rates = occupied_rates or {"ICU": 0.80, "ER": 0.55, "SURGERY": 0.70}
    snapshot_id = str(uuid.uuid4())
    timestamp = timestamp or datetime.now().astimezone().isoformat(timespec="seconds")
    records = []
    for department, count in sorted(capacity.items()):
        if count < 0:
            raise ValueError(f"capacity for {department} cannot be negative")
        rate = occupied_rates.get(department, 0.65)
        if not 0 <= rate <= 1:
            raise ValueError(f"occupied rate for {department} must be between 0 and 1")
        occupied_count = round(count * rate)
        occupied_beds = set(rng.sample(range(1, count + 1), occupied_count))
        for number in range(1, count + 1):
            occupied = number in occupied_beds
            records.append({
                "event_id": str(uuid.uuid4()),
                "snapshot_id": snapshot_id,
                "bed_id": f"{department}-{number:03d}",
                "department": department,
                "status": "OCCUPIED" if occupied else "AVAILABLE",
                "patient_id": f"BEDPAT-{department}-{number:03d}" if occupied else None,
                "timestamp": timestamp,
            })
    return records


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--topic", default="hospital_raw")
    parser.add_argument("--bootstrap", default="localhost:9092",
                        help="Use kafka:29092 when running inside Docker")
    parser.add_argument("--snapshots", type=int, default=1,
                        help="Number of complete snapshots to publish (0 means continuously)")
    parser.add_argument("--interval", type=float, default=30,
                        help="Seconds between snapshots")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--dry-run", action="store_true",
                        help="Print JSON records instead of publishing")
    args = parser.parse_args()
    if args.snapshots < 0 or args.interval < 0:
        parser.error("--snapshots and --interval must be non-negative")

    producer = None
    if not args.dry_run:
        try:
            from kafka import KafkaProducer
            producer = KafkaProducer(
                bootstrap_servers=args.bootstrap,
                acks="all",
                value_serializer=lambda value: json.dumps(value).encode("utf-8"),
                key_serializer=lambda key: key.encode("utf-8"),
            )
        except Exception as exc:
            sys.exit(f"Cannot connect to Kafka at {args.bootstrap}: {exc}")

    sent = 0
    snapshot_index = 0
    try:
        while args.snapshots == 0 or snapshot_index < args.snapshots:
            records = build_snapshot(seed=args.seed + snapshot_index)
            for record in records:
                if producer:
                    producer.send(args.topic, key=record["bed_id"], value=record)
                else:
                    print(json.dumps(record))
                sent += 1
            if producer:
                producer.flush()
            snapshot_index += 1
            if args.snapshots == 0 or snapshot_index < args.snapshots:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user", file=sys.stderr)
    finally:
        if producer:
            producer.close()
        print(f"Published {sent} bed records across {snapshot_index} snapshots", file=sys.stderr)


if __name__ == "__main__":
    main()
