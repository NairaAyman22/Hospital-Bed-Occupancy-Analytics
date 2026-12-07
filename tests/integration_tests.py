import psycopg2

conn = psycopg2.connect(
    host="localhost",
    port=5432,
    database="hospital_analytics",
    user="hospital_user",
    password="hospital_pass"
)


def query(sql):
    with conn.cursor() as cursor:
        cursor.execute(sql)
        return cursor.fetchone()


def test_admissions():
    hourly = query("""
        SELECT SUM(admissions), SUM(discharges)
        FROM admissions_hourly
    """)

    daily = query("""
        SELECT SUM(admissions), SUM(discharges)
        FROM admissions_daily
    """)
    assert hourly[0] is not None
    assert hourly == daily


def test_waiting():
    department = query("SELECT SUM(patients) FROM waiting_department")
    hourly = query("SELECT SUM(patients) FROM waiting_hourly")
    alerts = query( "SELECT SUM(patients) FROM waiting_alerts")
    assert department[0] is not None
    assert department == hourly == alerts


def test_occupancy():
    assert query("SELECT COUNT(*) FROM bed_occupancy")[0] > 0

    invalid = query("""
        SELECT COUNT(*) FROM bed_occupancy
        WHERE total_beds <>
        occupied_beds + available_beds + maintenance_beds
    """)

    assert invalid[0] == 0


def test_alerts():
    invalid = query("""
        SELECT COUNT(*) FROM bed_occupancy
        WHERE occupancy_status IS DISTINCT FROM
            CASE WHEN usable_occupancy_pct >= threshold_pct
                 THEN 'HIGH_OCCUPANCY'
                 ELSE 'NORMAL'
            END
    """)

    assert invalid[0] == 0


if __name__ == "__main__":
    try:
        tests = [test_admissions,test_waiting,test_occupancy,test_alerts]
        for test in tests:
            test()
            print(f"{test.__name__}: PASSED")
    finally:
        conn.close()