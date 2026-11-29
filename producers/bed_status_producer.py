import argparse
import json
import random
import re
import sys
import time
import uuid
from datetime import datetime, timedelta

DEFAULT_CAPACITY = {"ICU": 207, "ER": 25, "OPD": 43}
START_RATES = {"ICU": 0.80, "ER": 0.55, "OPD": 0.60, "SURGERY": 0.70}

ADMIT_PROB = {"ICU": 0.20, "ER": 0.30, "OPD": 0.35, "SURGERY": 0.15}
DISCHARGE_PROB = {"ICU": 0.05, "ER": 0.25, "OPD": 0.40, "SURGERY": 0.07}
MAINTENANCE_PROB = 0.02
REPAIR_PROB = 0.25


def load_surgery_bed_ids(path):
    bed_ids = set()
    first_snapshot_id = None
    with open(path, encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"invalid JSON on line {line_number} in {path}: {exc}")
            snapshot_id = record.get("snapshot_id")
            if not snapshot_id:
                raise ValueError(f"missing snapshot_id on line {line_number} in {path}")
            if first_snapshot_id is None:
                first_snapshot_id = snapshot_id
            elif snapshot_id != first_snapshot_id:
                break
            if record.get("department") == "SURGERY":
                bed_id = record.get("bed_id")
                if not isinstance(bed_id, str) or not re.fullmatch(r"SURGERY-[0-9]{3}", bed_id):
                    raise ValueError(f"invalid SURGERY bed_id on line {line_number} in {path}")
                bed_ids.add(bed_id)
    if not bed_ids:
        raise ValueError(f"no SURGERY bed IDs found in the first snapshot in {path}")
    return sorted(bed_ids, key=lambda bed_id: int(bed_id.rsplit("-", 1)[1]))


class BedState:
    def __init__(self, surgery_bed_ids, capacity=None, start_rates=None, seed=42):
        capacity = capacity or DEFAULT_CAPACITY
        start_rates = start_rates or START_RATES
        self.rng = random.Random(seed)
        self.patient_counter = 0
        self.beds = {}
        inventory = {
            department: [f"{department}-{number:03d}" for number in range(1, count + 1)]
            for department, count in capacity.items()
        }
        inventory["SURGERY"] = surgery_bed_ids
        for department, bed_ids in sorted(inventory.items()):
            rate = start_rates.get(department, 0.65)
            if not 0 <= rate <= 1:
                raise ValueError(f"start rate for {department} must be between 0 and 1")
            for bed_id in bed_ids:
                self.beds[bed_id] = {
                    "department": department,
                    "status": "AVAILABLE",
                    "patient_id": None,
                }
                if self.rng.random() < rate:
                    self._admit(bed_id)

    def _admit(self, bed_id):
        self.patient_counter += 1
        self.beds[bed_id].update(status="OCCUPIED", patient_id=f"P-{self.patient_counter}")

    def _free(self, bed_id, status="AVAILABLE"):
        self.beds[bed_id].update(status=status, patient_id=None)

    def step(self):
        for bed_id, bed in self.beds.items():
            department = bed["department"]
            roll = self.rng.random()
            if bed["status"] == "OCCUPIED":
                if roll < DISCHARGE_PROB.get(department, 0.10):
                    self._free(bed_id)
            elif bed["status"] == "AVAILABLE":
                if roll < MAINTENANCE_PROB:
                    self._free(bed_id, "MAINTENANCE")
                elif roll < MAINTENANCE_PROB + ADMIT_PROB.get(department, 0.20):
                    self._admit(bed_id)
            elif roll < REPAIR_PROB:
                self._free(bed_id)

    def snapshot(self, timestamp):
        snapshot_id = str(uuid.uuid4())
        return [
            {
                "event_id": str(uuid.uuid4()),
                "snapshot_id": snapshot_id,
                "bed_id": bed_id,
                "department": bed["department"],
                "status": bed["status"],
                "patient_id": bed["patient_id"],
                "timestamp": timestamp,
            }
            for bed_id, bed in self.beds.items()
        ]


def main():
    parser = argparse.ArgumentParser(
        description="Generate periodic, complete snapshots of hospital bed status for Kafka"
    )
    parser.add_argument("--topic", default="hospital_raw")
    parser.add_argument(
        "--bootstrap",
        default="localhost:9092",
        help="Use kafka:29092 when running inside Docker",
    )
    parser.add_argument(
        "--snapshots",
        type=int,
        default=1,
        help="Number of complete snapshots to publish (0 means continuously)",
    )
    parser.add_argument(
        "--interval",
        type=float,
        default=30,
        help="Seconds between snapshots (live mode)",
    )
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print JSON records instead of publishing",
    )
    parser.add_argument(
        "--output",
        help="Write JSON lines to this file instead of publishing",
    )
    parser.add_argument(
        "--inventory-file",
        default="data/sample_data/beds_sample.json",
        help="Read the Surgery bed IDs from the first complete snapshot in this file",
    )
    parser.add_argument(
        "--step-minutes",
        type=int,
        default=15,
        help="Simulated minutes between snapshots in --dry-run/--output mode",
    )
    args = parser.parse_args()
    if args.snapshots < 0 or args.interval < 0:
        parser.error("--snapshots and --interval must be non-negative")
    try:
        surgery_bed_ids = load_surgery_bed_ids(args.inventory_file)
    except (OSError, ValueError) as exc:
        parser.error(str(exc))

    simulated = args.dry_run or bool(args.output)
    producer = None
    if not simulated:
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

    state = BedState(surgery_bed_ids=surgery_bed_ids, seed=args.seed)
    out_file = open(args.output, "w", encoding="utf-8") if args.output else None
    clock = datetime.now().astimezone().replace(microsecond=0)
    sent = 0
    snapshot_index = 0
    try:
        while args.snapshots == 0 or snapshot_index < args.snapshots:
            if snapshot_index > 0:
                state.step()
            if simulated:
                timestamp = (
                    clock + timedelta(minutes=args.step_minutes * snapshot_index)
                ).isoformat()
            else:
                timestamp = datetime.now().astimezone().isoformat(timespec="seconds")
            for record in state.snapshot(timestamp):
                if producer:
                    producer.send(args.topic, key=record["bed_id"], value=record)
                elif out_file:
                    out_file.write(json.dumps(record) + "\n")
                else:
                    print(json.dumps(record))
                sent += 1
            if producer:
                producer.flush()
            snapshot_index += 1
            if not simulated and (args.snapshots == 0 or snapshot_index < args.snapshots):
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\nStopped by user", file=sys.stderr)
    finally:
        if producer:
            producer.close()
        if out_file:
            out_file.close()
        print(f"Published {sent} bed records across {snapshot_index} snapshots", file=sys.stderr)


if __name__ == "__main__":
    main()
