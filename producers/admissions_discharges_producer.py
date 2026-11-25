import argparse
import json
import math
import random
import re
import sys
import time
import uuid
import warnings
from collections import defaultdict, deque
from datetime import datetime, timedelta
"""{
  "event_id": "uuid",
  "event_type": "ADMIT",
  "patient_id": "P-1234",
  "department": "ER",
  "bed_id": "ER-5",
  "timestamp": "2026-11-24T22:30:15",
  "wait_minutes": 12
}"""

TOPIC = "hospital_raw"
CAPACITY = {"ICU": 20, "ER": 40, "SURGERY": 30}   
DEPTS = ("ICU", "ER", "SURGERY")
 
 
class HospitalSimulator:
    def __init__(self, scenario="normal"):
        self.scenario = scenario
        
        self.beds = {d: {f"{d}-{i}": None for i in range(1, c + 1)}
                     for d, c in CAPACITY.items()}
 
    def occupied(self, dept):
        return sum(1 for p in self.beds[dept].values() if p is not None)
 
    def occupancy(self, dept):
        return self.occupied(dept) / CAPACITY[dept]
 
    def time_factor(self, dept, hour):
       
        if self.scenario == "icu_surge" and dept == "ICU":
            return 12.0
        if dept == "ER":
            return 3.0 if (hour >= 20 or hour < 4) else 1.5   
        if dept == "SURGERY":
            return 3.0 if 8 <= hour <= 13 else 0.7 
        return 1.5                                           
 
    def dept_weight(self, dept, hour):
        return self.time_factor(dept, hour)
 
    def wait_time(self, dept, factor=1.0):
        occ = self.occupancy(dept)
        base = 5 + 120 * occ ** 2         
        return max(0, min(180, int(random.gauss(base * factor, 10))))
 
    @staticmethod
    def patient_id():
        return f"P-{random.randint(1000, 9999)}"
 
    def next_event(self, sim_time):
        hour = sim_time.hour
        depts = list(CAPACITY)
        dept = random.choices(
            depts, weights=[self.dept_weight(d, hour) for d in depts])[0]
 
        free = [b for b, p in self.beds[dept].items() if p is None]
        busy = [b for b, p in self.beds[dept].items() if p is not None]
        occ = self.occupancy(dept)
 
        admit_w = self.time_factor(dept, hour) * (1 - occ) if free else 0
        discharge_w = 1.0 * occ if busy else 0
        wait_w = 0.15 + 0.6 * occ
        action = random.choices(
            ["ADMIT", "DISCHARGE", "WAITING"],
            weights=[admit_w, discharge_w, wait_w])[0]
 
        if action == "ADMIT":
            bed = random.choice(free)
            pid = self.patient_id()
            self.beds[dept][bed] = pid
            return self._event("ADMIT", dept, bed, pid,
                               self.wait_time(dept, 0.5), sim_time)
        if action == "DISCHARGE":
            bed = random.choice(busy)
            pid = self.beds[dept][bed]
            self.beds[dept][bed] = None
            return self._event("DISCHARGE", dept, bed, pid, 0, sim_time)
        return self._event("WAITING", dept, None, self.patient_id(),
                           self.wait_time(dept), sim_time)
 
    @staticmethod
    def _event(etype, dept, bed, pid, wait, sim_time):
        return {
            "event_id": str(uuid.uuid4()),
            "event_type": etype,
            "patient_id": pid,
            "department": dept,
            "bed_id": bed,
            "timestamp": sim_time.isoformat(timespec="seconds"),
            "wait_minutes": wait,
        }
 
 
def make_bad_event(sim_time):
    
    e = HospitalSimulator._event(
        random.choice(["ADMIT", "DISCHARGE", "WAITING"]),
        random.choice(list(CAPACITY)), "ICU-1", f"P-{random.randint(1000, 9999)}",
        random.randint(0, 60), sim_time)
    kind = random.choice(["bad_dept", "null_time", "bad_time", "neg_wait", "missing_field"])
    if kind == "bad_dept":
        e["department"] = random.choice(["XYZ", "", "icu ", "Cardio"])
    elif kind == "null_time":
        e["timestamp"] = None
    elif kind == "bad_time":
        e["timestamp"] = "not-a-time"
    elif kind == "neg_wait":
        e["wait_minutes"] = -random.randint(1, 50)
    else:
        e.pop("patient_id", None)
    return e, kind
 
 
def build_producer(bootstrap):
    from kafka import KafkaProducer
    try:
        return KafkaProducer(
            bootstrap_servers=bootstrap,
            acks="all",
            retries=5,
            linger_ms=10,
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            key_serializer=lambda k: k.encode("utf-8") if k else None,
        )
    except Exception as exc:   # الاسم NoBrokersAvailable اتشال في kafka-python 3.x، فبنمسك أي خطأ اتصال
        sys.exit(f"[ERROR] مش قادر أتصل بـ Kafka على {bootstrap}  ({type(exc).__name__}).\n"
                 "اتأكد إن `docker compose up -d` شغال وإن الـ container اسمه kafka وحالته healthy.")
 
 
def run_random(args, producer):
    if args.seed is not None:
        random.seed(args.seed)
    sim_time = datetime.now()
    if args.start_hour is not None:
        sim_time = sim_time.replace(hour=args.start_hour, minute=0, second=0, microsecond=0)
 
    sim = HospitalSimulator(args.scenario)
    counts = {"ADMIT": 0, "DISCHARGE": 0, "WAITING": 0, "BAD": 0}
    n = 0
    print(f"[START] source=random topic={args.topic} scenario={args.scenario} dry_run={args.dry_run}")
    try:
        while args.max_events == 0 or n < args.max_events:
            event = sim.next_event(sim_time)
            outgoing = [(event["department"], event)]
            counts[event["event_type"]] += 1
            if random.random() < args.error_rate:
                bad, _ = make_bad_event(sim_time)
                outgoing.append((None, bad))
                counts["BAD"] += 1
            for key, ev in outgoing:
                if producer:
                    producer.send(args.topic, key=key, value=ev)
                print(json.dumps(ev, ensure_ascii=False))
            for d, c in CAPACITY.items():
                assert 0 <= sim.occupied(d) <= c, f"occupancy out of range in {d}"
            n += 1
            sim_time += timedelta(seconds=args.interval * args.speed)
            if not args.dry_run:
                time.sleep(args.interval)
    except KeyboardInterrupt:
        print("\n[STOP] اتوقف بإيدك")
    finally:
        print("\n=== ملخص ===")
        print(f"أحداث: {counts}")
        for d, c in CAPACITY.items():
            print(f"{d}: مشغول {sim.occupied(d)}/{c} ({sim.occupancy(d):.0%})")
 
 
# =====================================================================
#  CSV REPLAY MODE
# =====================================================================
def norm(s):
    return re.sub(r"[^a-z0-9]", "", str(s).lower())
 
 
def find_col(columns, candidates, override=None, exact_only=False):
    """يدوّر على العمود بالاسم بعد التنضيف (مش حساس لحالة الحروف ولا للرموز)."""
    if override:
        for c in columns:
            if c == override or norm(c) == norm(override):
                return c
        sys.exit(f"[ERROR] العمود '{override}' مش موجود. الأعمدة المتاحة:\n  " + "\n  ".join(map(str, columns)))
    normed = {c: norm(c) for c in columns}
    for cand in candidates:
        for c, n in normed.items():
            if n == cand:
                return c
    if not exact_only:
        for cand in candidates:
            for c, n in normed.items():
                if cand in n:
                    return c
    return None
 
 
# توزيع ساعات الدخول/الخروج (الداتا سيت فيها تاريخ بس من غير ساعة)
def _weights(fn):
    return [fn(h) for h in range(24)]
 
 
ADMIT_HOUR_W = {
    "ER": _weights(lambda h: 3.0 if (h >= 20 or h < 4) else 1.5),     # أزحم بالليل
    "SURGERY": _weights(lambda h: 3.0 if 8 <= h <= 13 else 0.7),      # الصبح
    "ICU": _weights(lambda h: 1.0),
}
DISCHARGE_HOUR_W = _weights(lambda h: 4.0 if 10 <= h <= 16 else 0.4)  # الخروج ظهرًا
 
 
def pick_hour(rng, weights):
    return rng.choices(range(24), weights=weights)[0]
 
 
class Seg:
    """فترة إقامة مريض في قسم واحد."""
    __slots__ = ("pid", "dept", "start", "end")
 
    def __init__(self, pid, dept, start, end):
        self.pid, self.dept, self.start, self.end = pid, dept, start, end
 
 
def base_dept(type_value):
    t = norm(type_value)
    # في الداتا القيم هي E (طوارئ) و O (OPD)
    if "emerg" in t or t in ("e", "er", "ed"):
        return "ER"
    return "SURGERY"
 
 
def load_segments(args, rng):
    try:
        import pandas as pd
    except ImportError:
        sys.exit("[ERROR] محتاج pandas: pip install pandas")
    warnings.filterwarnings("ignore")
 
    try:
        df = pd.read_csv(args.file)
    except UnicodeDecodeError:
        df = pd.read_csv(args.file, encoding="latin-1")
    cols = list(df.columns)
 
    c_doa = find_col(cols, ["doa", "dateofadmission", "admissiondate", "admitdate", "admissiontime", "admittime"], args.doa_col)
    c_dod = find_col(cols, ["dod", "dateofdischarge", "dischargedate", "dischargetime", "dischargedatetime"], args.dod_col)
    c_pid = find_col(cols, ["mrdno", "mrd", "patientid", "patientno"], args.patient_col)
    c_type = find_col(cols, ["typeofadmissionemergencyopd", "typeofadmission", "admissiontype", "admissionsource"], args.type_col)
    c_icu = find_col(cols, ["durationofintensiveunitstay", "icuduration", "icudays", "icustay", "intensive"], args.icu_col)
    if not c_doa or not c_dod:
        sys.exit("[ERROR] ماقدرتش ألاقي عمود تاريخ الدخول/الخروج. استخدم --doa-col و --dod-col.\nالأعمدة:\n  "
                 + "\n  ".join(map(str, cols)))
 
    print(f"[DATA] rows={len(df)}  admit_col={c_doa!r}  discharge_col={c_dod!r}  patient_col={c_pid!r}  "
          f"type_col={c_type!r}  icu_col={c_icu!r}")
 
    def parse(df_, dayfirst):
        return (pd.to_datetime(df_[c_doa], errors="coerce", dayfirst=dayfirst),
                pd.to_datetime(df_[c_dod], errors="coerce", dayfirst=dayfirst))
 
    c_my = find_col(cols, ["monthyear"], exact_only=True)
    if args.dayfirst == "auto" and c_my:
        # الملف فيه صيغتين للتاريخ (m/d/yyyy و dd/mm/yyyy) متلخبطين في نفس العمود.
        # عمود "month year" بيقول شهر الدخول الحقيقي، فبنختار الصيغة اللي تطابقه لكل صف لوحده.
        my = pd.to_datetime(df[c_my].astype(str).str.strip(), errors="coerce", format="%b-%y")
 
        def _p(col, fmt):
            return pd.to_datetime(df[col], errors="coerce", format=fmt)
 
        a_m, a_d = _p(c_doa, "%m/%d/%Y"), _p(c_doa, "%d/%m/%Y")
        b_m, b_d = _p(c_dod, "%m/%d/%Y"), _p(c_dod, "%d/%m/%Y")
 
        c_dur = find_col(cols, ["durationofstay"], exact_only=True)
        dur = pd.to_numeric(df[c_dur], errors="coerce") if c_dur else None
 
        def _ok(a, b):
            stay = (b - a).dt.days
            same_month = (a.dt.year == my.dt.year) & (a.dt.month == my.dt.month)
            ok = same_month & (stay >= 0) & (stay <= 365)
            if dur is not None:                          # مدة الإقامة المسجلة لازم تطابق الفرق بين التاريخين (±2 يوم)
                ok &= (stay - dur).abs() <= 2
            return ok
 
        ok_m, ok_d = _ok(a_m, b_m), _ok(a_d, b_d)
        use_d = ok_d & ~ok_m
        doa = a_m.where(~use_d, a_d)
        dod = b_m.where(~use_d, b_d)
        bad = ~(ok_m | ok_d)
        doa, dod = doa.mask(bad), dod.mask(bad)          # صفوف تواريخها مش منطقية -> تتشال
        print(f"[DATA] date format: per-row (m/d vs d/m) resolved using 'month year' column; "
              f"m/d rows={int(ok_m.sum())}, d/m rows={int(use_d.sum())}, unusable={int(bad.sum())}")
    elif args.dayfirst == "auto":
        best = None
        for dayfirst in (False, True):
            a, b = parse(df, dayfirst)
            score = int(((b >= a) & a.notna() & b.notna()).sum())
            if best is None or score > best[0]:
                best = (score, dayfirst, a, b)
        _, dayfirst, doa, dod = best
        print(f"[DATA] date format detected: {'day-first (dd/mm/yyyy)' if dayfirst else 'month-first (mm/dd/yyyy)'}")
    else:
        doa, dod = parse(df, args.dayfirst == "yes")
 
    doa_l, dod_l = doa.tolist(), dod.tolist()
    types = df[c_type].tolist() if c_type else None
    pids = df[c_pid].tolist() if c_pid else None
    icus = pd.to_numeric(df[c_icu], errors="coerce").fillna(0).tolist() if c_icu else None
 
    from_d = datetime.fromisoformat(args.from_date) if args.from_date else None
    to_d = datetime.fromisoformat(args.to_date) + timedelta(days=1) if args.to_date else None
 
    segs, dropped, kept = [], 0, 0
    for i in range(len(df)):
        a, b = doa_l[i], dod_l[i]
        if pd.isna(a) or pd.isna(b) or b < a:
            dropped += 1
            continue
        a, b = a.to_pydatetime(), b.to_pydatetime()
        if (from_d and a < from_d) or (to_d and a >= to_d):
            continue
        if args.limit_rows and kept >= args.limit_rows:
            break
        kept += 1
 
        dept = base_dept(types[i]) if types else "SURGERY"
        pid = f"P-{pids[i]}" if pids is not None and not pd.isna(pids[i]) else f"P-{i + 1}"
 
        # الساعة: لو التاريخ من غير وقت نولّد ساعة واقعية
        if a.hour == a.minute == a.second == 0:
            start = a.replace(hour=pick_hour(rng, ADMIT_HOUR_W[dept]), minute=rng.randint(0, 59), second=rng.randint(0, 59))
        else:
            start = a
        if b.hour == b.minute == b.second == 0:
            end = b.replace(hour=pick_hour(rng, DISCHARGE_HOUR_W), minute=rng.randint(0, 59), second=rng.randint(0, 59))
        else:
            end = b
        if end < start + timedelta(hours=2):          # نفس اليوم أو خروج قبل الدخول بالصدفة
            end = start + timedelta(hours=rng.randint(3, 10))
 
        icu_days = float(icus[i]) if icus is not None else 0.0
        if icu_days > 0:
            icu_end = start + timedelta(hours=max(icu_days * 24, 6))
            if icu_end >= end - timedelta(hours=2):
                segs.append(Seg(pid, "ICU", start, end))
            else:
                segs.append(Seg(pid, "ICU", start, icu_end))
                segs.append(Seg(pid, dept, icu_end, end))
        else:
            segs.append(Seg(pid, dept, start, end))
 
    print(f"[DATA] patients_used={kept}  rows_dropped_bad_dates={dropped}  segments={len(segs)}")
    if not segs:
        sys.exit("[ERROR] مفيش صفوف صالحة (راجع الأعمدة أو نطاق التواريخ).")
    return segs
 
 
def compute_capacity(segs, pct):
    """السعة = نسبة مئوية (95 افتراضي) من الإشغال المتزامن الفعلي في الداتا."""
    ev = []
    for s in segs:
        ev.append((s.start, 1, s.dept))
        ev.append((s.end, -1, s.dept))
    ev.sort(key=lambda x: (x[0], x[1]))
    occ, samples = defaultdict(int), defaultdict(list)
    for _, delta, d in ev:
        occ[d] += delta
        samples[d].append(occ[d])
    caps = {}
    for d in DEPTS:
        xs = sorted(samples.get(d, [0]))
        k = max(0, min(len(xs) - 1, int(math.ceil(pct / 100 * len(xs))) - 1))
        caps[d] = max(5, xs[k])
    return caps
 
 
def parse_capacity_arg(text):
    caps = {}
    for part in text.split(","):
        k, v = part.split("=")
        caps[k.strip().upper()] = int(v)
    missing = [d for d in DEPTS if d not in caps]
    if missing:
        sys.exit(f"[ERROR] --capacity ناقص الأقسام: {missing}")
    return caps
 
 
def build_events(segs, caps, rng):
    """يمشّي الأحداث بالترتيب الزمني ويحافظ على حالة الأسرّة. بيرجّع [(timestamp, event_dict)]."""
    entries = []
    for sid, s in enumerate(segs):
        entries.append((s.start, 1, sid))
        entries.append((s.end, 0, sid))        # 0 قبل 1: الخروج قبل الدخول لو نفس الوقت
    entries.sort()
 
    free = {d: set(range(1, caps[d] + 1)) for d in DEPTS}
    queue = {d: deque() for d in DEPTS}
    queued_at, seg_bed = {}, {}
    out = []
    stats = {"left_queue": 0, "queued": 0}
 
    def ev(etype, s, ts, bed, wait):
        e = {
            "event_id": str(uuid.UUID(int=rng.getrandbits(128), version=4)),
            "event_type": etype,
            "patient_id": s.pid,
            "department": s.dept,
            "bed_id": bed,
            "timestamp": None,
            "wait_minutes": int(wait),
        }
        out.append((ts, e))
 
    def occupancy(d):
        return (caps[d] - len(free[d])) / caps[d]
 
    for ts, kind, sid in entries:
        s = segs[sid]
        d = s.dept
        if kind == 1:                                              # ADMIT
            if free[d]:
                b = rng.choice(sorted(free[d]))
                free[d].remove(b)
                seg_bed[sid] = b
                triage = max(0, min(240, int(rng.gauss((5 + 120 * occupancy(d) ** 2) * 0.5, 10))))
                ev("ADMIT", s, ts, f"{d}-{b}", triage)
            else:                                                  # القسم ممتلئ -> انتظار
                queue[d].append(sid)
                queued_at[sid] = ts
                stats["queued"] += 1
                ev("WAITING", s, ts, None, min(240, 15 * len(queue[d]) + rng.randint(5, 30)))
        else:                                                      # DISCHARGE
            if sid in seg_bed:
                b = seg_bed.pop(sid)
                free[d].add(b)
                ev("DISCHARGE", s, ts, f"{d}-{b}", 0)
                while queue[d] and free[d]:                        # أول مريض في الطابور ياخد السرير
                    q = queue[d].popleft()
                    if q not in queued_at:
                        continue
                    waited = (ts - queued_at.pop(q)).total_seconds() / 60
                    nb = rng.choice(sorted(free[d]))
                    free[d].remove(nb)
                    seg_bed[q] = nb
                    ev("ADMIT", segs[q], ts, f"{d}-{nb}", min(240, waited))
            elif sid in queued_at:                                 # خرج وهو لسه مستني
                queued_at.pop(sid)
                try:
                    queue[d].remove(sid)
                except ValueError:
                    pass
                stats["left_queue"] += 1
    return out, stats
 
 
def run_csv(args, producer):
    rng = random.Random(args.seed)
    segs = load_segments(args, rng)
    caps = parse_capacity_arg(args.capacity) if args.capacity else compute_capacity(segs, args.capacity_percentile)
    print(f"[CAPACITY] {json.dumps(caps)}   <- بلّغ باقي الفريق بالأرقام دي")
 
    events, stats = build_events(segs, caps, rng)
 
    shift = timedelta(0)
    if args.timestamps == "shift":
        today = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        first_day = events[0][0].replace(hour=0, minute=0, second=0, microsecond=0)
        shift = timedelta(days=((today - first_day).days // 7) * 7)      # مضاعفات 7 عشان يوم الأسبوع يفضل ثابت
        print(f"[TIME] shifted by {shift.days} days (day-of-week preserved)")
    print(f"[START] source=csv topic={args.topic} events={len(events)} dry_run={args.dry_run} "
          f"first={events[0][0] + shift:%Y-%m-%d} last={events[-1][0] + shift:%Y-%m-%d}")
 
    counts = {"ADMIT": 0, "DISCHARGE": 0, "WAITING": 0, "BAD": 0}
    prev = None
    n = 0
    try:
        for ts, e in events:
            if args.max_events and n >= args.max_events:
                break
            ts_out = ts + shift
            e["timestamp"] = ts_out.isoformat(timespec="seconds")
            outgoing = [(e["department"], e)]
            counts[e["event_type"]] += 1
            if rng.random() < args.error_rate:
                random.seed(rng.getrandbits(32))
                bad, _ = make_bad_event(ts_out)
                outgoing.append((None, bad))
                counts["BAD"] += 1
            for key, ev_ in outgoing:
                if producer:
                    producer.send(args.topic, key=key, value=ev_)
                print(json.dumps(ev_, ensure_ascii=False))
            n += 1
            if not args.dry_run and prev is not None:
                time.sleep(min(max((ts - prev).total_seconds() / args.speed, 0), args.max_sleep))
            prev = ts
    except KeyboardInterrupt:
        print("\n[STOP] اتوقف بإيدك")
    finally:
        print("\n=== ملخص ===")
        print(f"أحداث اتبعتت: {counts}")
        print(f"السعة: {caps} | اتحطوا في طابور: {stats['queued']} | خرجوا وهما مستنيين: {stats['left_queue']}")
 
 
# =====================================================================
def main():
    ap = argparse.ArgumentParser(description="Hospital events producer")
    ap.add_argument("--source", choices=["random", "csv"], default="random")
    ap.add_argument("--file", help="مسار ملف الـ CSV (مع --source csv)")
    ap.add_argument("--bootstrap", default="localhost:9092",
                    help="عنوان Kafka (جوه Docker استخدم kafka:29092)")
    ap.add_argument("--topic", default=TOPIC)
    ap.add_argument("--error-rate", type=float, default=0.05, help="نسبة الأحداث الغلط الإضافية")
    ap.add_argument("--max-events", type=int, default=0, help="0 = بلا نهاية / كل الأحداث")
    ap.add_argument("--dry-run", action="store_true", help="اطبع بس من غير ما تبعت لـ Kafka")
    ap.add_argument("--seed", type=int, default=None)
 
    r = ap.add_argument_group("random mode")
    r.add_argument("--interval", type=float, default=0.5, help="ثواني بين كل حدث")
    r.add_argument("--start-hour", type=int, default=None, help="ابدأ المحاكاة من ساعة معينة (0-23)")
    r.add_argument("--scenario", choices=["normal", "icu_surge"], default="normal")
    r.add_argument("--speed", type=float, default=None,
                   help="random: سرعة الساعة (default 1) | csv: ثواني محاكاة لكل ثانية حقيقية (default 86400 = يوم/ثانية)")
 
    c = ap.add_argument_group("csv mode")
    c.add_argument("--doa-col"); c.add_argument("--dod-col"); c.add_argument("--type-col")
    c.add_argument("--icu-col"); c.add_argument("--patient-col")
    c.add_argument("--dayfirst", choices=["auto", "yes", "no"], default="auto", help="صيغة التاريخ")
    c.add_argument("--from-date", help="YYYY-MM-DD: ابدأ من تاريخ الدخول ده")
    c.add_argument("--to-date", help="YYYY-MM-DD: لحد تاريخ الدخول ده")
    c.add_argument("--limit-rows", type=int, default=0, help="استخدم أول N مريض بس")
    c.add_argument("--capacity", help='حدد السعة يدويًا: "ICU=20,ER=40,SURGERY=30"')
    c.add_argument("--capacity-percentile", type=float, default=95.0,
                   help="السعة = النسبة المئوية دي من الإشغال الفعلي (الباقي بيتحول لانتظار)")
    c.add_argument("--timestamps", choices=["original", "shift"], default="original",
                   help="shift = حرّك التواريخ لتبدأ النهارده (بمضاعفات 7 أيام)")
    c.add_argument("--max-sleep", type=float, default=2.0, help="أقصى انتظار بين حدثين (ثواني)")
    args = ap.parse_args()
 
    if args.source == "csv":
        if not args.file:
            sys.exit("[ERROR] --source csv محتاج --file")
        if args.speed is None:
            args.speed = 86400.0
    elif args.speed is None:
        args.speed = 1.0
 
    producer = None if args.dry_run else build_producer(args.bootstrap)
    try:
        (run_csv if args.source == "csv" else run_random)(args, producer)
    finally:
        if producer:
            producer.flush()
            producer.close()
 

if __name__ == "__main__":
    main()
 
