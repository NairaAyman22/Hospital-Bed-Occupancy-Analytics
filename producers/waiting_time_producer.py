import csv
import random
import uuid
from datetime import datetime, timedelta
from json import dumps
from time import sleep
from kafka import KafkaProducer

CSV_FILE = "HDHI Admission data.csv"
TOPIC = "hospital_raw"
BOOTSTRAP = "localhost:9092"      
DELAY = 0.01                      
BAD_RATE = 0.05                   
LIMIT = 0                     
DRY_RUN = False                 


WAIT_RANGES = {"ICU": (0, 20), "ER": (5, 45), "OPD": (10, 60)}

rng = random.Random(42)

def pick_department(row):
    try:
        icu_days = float(row["duration of intensive unit stay"])
    except ValueError:
        icu_days = 0
    if icu_days > 0:
        return "ICU"
    if row["TYPE OF ADMISSION-EMERGENCY/OPD"].strip() == "E":
        return "ER"
    return "OPD"


def read_date(row):
    month_year = row["month year"].strip()          
    for fmt in ("%m/%d/%Y", "%d/%m/%Y"):
        try:
            date = datetime.strptime(row["D.O.A"].strip(), fmt)
        except ValueError:
            continue
        if date.strftime("%b-%y") == month_year:
            return date
    return None


def make_wait_minutes(department):
    low, high = WAIT_RANGES[department]
    wait = rng.randint(low, high)
    if rng.random() < 0.10:                          
        wait = wait + rng.randint(30, 100)
    return min(wait, 240)


def read_events():
    events = []
    with open(CSV_FILE, newline="", encoding="utf-8-sig") as f:
        for row in csv.DictReader(f):
            date = read_date(row)
            patient_number = row["MRD No."].strip()
            if date is None or not patient_number.isdigit():
                continue                              
            department = pick_department(row)
            when = date + timedelta(hours=rng.randint(0, 23),
                                    minutes=rng.randint(0, 59),
                                    seconds=rng.randint(0, 59))
            events.append({
                "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
                "event_type": "WAITING",
                "patient_id": "P-" + patient_number,
                "department": department,
                "bed_id": None,                      
                "timestamp": when.strftime("%Y-%m-%dT%H:%M:%S"),
                "wait_minutes": make_wait_minutes(department),
            })
    events.sort(key=lambda e: e["timestamp"])
    return events


def make_bad_copy(event):
    bad = dict(event)
    bad["event_id"] = str(uuid.UUID(int=rng.getrandbits(128), version=4))
    kind = rng.choice(["null_time", "text_time", "wrong_format", "negative_wait", "department", "no_patient"])
    if kind == "null_time":
        bad["timestamp"] = None
    elif kind == "text_time":
        bad["timestamp"] = "not-a-time"
    elif kind == "wrong_format":
        old = datetime.strptime(event["timestamp"], "%Y-%m-%dT%H:%M:%S")
        bad["timestamp"] = old.strftime("%d/%m/%Y %H:%M")
    elif kind == "negative_wait":
        bad["wait_minutes"] = -rng.randint(1, 50)
    elif kind == "department":
        bad["department"] = rng.choice(["XYZ", "", "Cardio"])
    else:
        del bad["patient_id"]
    return bad


def main():
    events = read_events()
    if LIMIT:
        events = events[:LIMIT]
    print("Waiting events:", len(events))

    producer = None
    if not DRY_RUN:
        producer = KafkaProducer(bootstrap_servers=[BOOTSTRAP],
                                 value_serializer=lambda x: dumps(x).encode("utf-8"))

    bad_count = 0
    for event in events:
        messages = [event]
        if rng.random() < BAD_RATE:
            messages.append(make_bad_copy(event))
            bad_count = bad_count + 1
        for message in messages:
            if DRY_RUN:
                print(dumps(message))
            else:
                producer.send(TOPIC, value=message)
        sleep(DELAY)

    if producer:
        producer.flush()
        producer.close()
    print("Done. Bad messages added:", bad_count)


if __name__ == "__main__":
    main()
