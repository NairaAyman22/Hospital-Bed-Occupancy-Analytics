import argparse
import json
import random
import sys
import time
import uuid
import pandas as pd

OPD_DEPARTMENT = "OPD"

def load_patients(path):
   
    df = pd.read_csv(path)

    month = pd.to_datetime(df["month year"].astype(str).str.strip(), format="%b-%y", errors="coerce").dt.to_period("M")
    stay_days = pd.to_numeric(df["DURATION OF STAY"], errors="coerce")

    def try_format(fmt):
        admit = pd.to_datetime(df["D.O.A"], format=fmt, errors="coerce")
        discharge = pd.to_datetime(df["D.O.D"], format=fmt, errors="coerce")
        days = (discharge - admit).dt.days
        good = (admit.dt.to_period("M") == month) & (days >= 0) & ((days - stay_days).abs() <= 2)
        return admit, discharge, good

    admit1, discharge1, ok1 = try_format("%m/%d/%Y")
    admit2, discharge2, ok2 = try_format("%d/%m/%Y")
    use_second = ok2 & ~ok1

    df["admit_date"] = admit1.where(~use_second, admit2)
    df["discharge_date"] = discharge1.where(~use_second, discharge2)
    return df[ok1 | ok2].copy()


def pick_department(row):

    icu_days = pd.to_numeric(row["duration of intensive unit stay"], errors="coerce")
    if pd.notna(icu_days) and icu_days > 0:
        return "ICU"
    if row["TYPE OF ADMISSION-EMERGENCY/OPD"] == "E":
        return "ER"
    return OPD_DEPARTMENT


def make_event(kind, patient_id, department, when, rng):
    return {
        "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
        "event_type": kind,
        "patient_id": patient_id,
        "department": department,
        "bed_id": None,          
        "timestamp": when.strftime("%Y-%m-%dT%H:%M:%S"),
        "wait_minutes": 0,         
    }


def build_events(df, random_hours, rng):
    events = []
    for _, row in df.iterrows():
        patient_id = f"P-{row['MRD No.']}"
        department = pick_department(row)

        admit_hour, discharge_hour = 8, 12
        if random_hours:
            admit_hour, discharge_hour = rng.randint(0, 23), rng.randint(8, 18)
        start = row["admit_date"] + pd.Timedelta(hours=admit_hour)
        end = row["discharge_date"] + pd.Timedelta(hours=discharge_hour)
        if end <= start:                   
            end = start + pd.Timedelta(hours=3)

        events.append(make_event("ADMIT", patient_id, department, start, rng))
        events.append(make_event("DISCHARGE", patient_id, department, end, rng))

    events.sort(key=lambda e: e["timestamp"])  
    return events



def make_bad_copy(event, rng):
    bad = dict(event)
    bad["event_id"] = str(uuid.UUID(int=rng.getrandbits(128), version=4))
    kind = rng.choice(["department", "null_time", "bad_time", "neg_wait", "no_patient"])
    if kind == "department":
        bad["department"] = rng.choice(["XYZ", "", "icu ", "Cardio"])
    elif kind == "null_time":
        bad["timestamp"] = None
    elif kind == "bad_time":
        bad["timestamp"] = "not-a-time"
    elif kind == "neg_wait":
        bad["wait_minutes"] = -rng.randint(1, 50)
    else:
        del bad["patient_id"]
    return bad


def main():
    ap = argparse.ArgumentParser(description="Admissions & Discharges producer")
    ap.add_argument("--file", default="HDHI Admission data.csv")
    ap.add_argument("--topic", default="hospital_raw")
    ap.add_argument("--bootstrap", default="localhost:9092", help="جوه Docker: kafka:29092")
    ap.add_argument("--limit", type=int, default=0, help="the number of events to send (0 = all)")
    ap.add_argument("--delay", type=float, default=0.01, help="latency between events in seconds (0 = no delay)")
    ap.add_argument("--bad-rate", type=float, default=0.05, help="the rate of extra bad events to send (0 = none)")
    ap.add_argument("--random-hours", action="store_true", help="randomize the admit/discharge hours (default = 8am/12pm)")
    ap.add_argument("--seed", type=int, default=42, help="the random seed (default = 42)")
    ap.add_argument("--dry-run", action="store_true", help="print events without sending to Kafka")
    args = ap.parse_args()

    rng = random.Random(args.seed)
    patients = load_patients(args.file)
    events = build_events(patients, args.random_hours, rng)
    if args.limit:
        events = events[: args.limit]
    print(f"[DATA] patients={len(patients)}  events={len(events)}  "
          f"from {events[0]['timestamp']} to {events[-1]['timestamp']}", file=sys.stderr)
    print("[NOTE] time of day is SIMULATED (the dataset has dates only); dates are real.", file=sys.stderr)

    producer = None
    if not args.dry_run:
        from kafka import KafkaProducer
        try:
            producer = KafkaProducer(
                bootstrap_servers=args.bootstrap,
                acks="all",
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                key_serializer=lambda k: k.encode("utf-8") if k else None,
            )
        except Exception as exc:
            sys.exit(f"[ERROR]{args.bootstrap} ({type(exc).__name__}). "
                     f"Make sure Kafka is running and the topic exists. {exc}")

    sent = bad = 0
    try:
        for event in events:
            to_send = [(event["department"], event)]
            if rng.random() < args.bad_rate:
                to_send.append((None, make_bad_copy(event, rng)))
                bad += 1
            for key, e in to_send:
                if producer:
                    producer.send(args.topic, key=key, value=e)
                else:
                    print(json.dumps(e))
            sent += 1
            if producer:
                time.sleep(args.delay)
    except KeyboardInterrupt:
        print("\n[STOP] stopped by user", file=sys.stderr)
    finally:
        if producer:
            producer.flush()
            producer.close()
        print(f"[DONE] events sent={sent}  extra bad events={bad}  topic={args.topic}", file=sys.stderr)


if __name__ == "__main__":
    main()
