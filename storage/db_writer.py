from pyspark.sql.functions import col
URL = "jdbc:postgresql://postgres:5432/hospital_analytics"

PROPERTIES = {
    "user": "hospital_user",
    "password": "hospital_pass",
    "driver": "org.postgresql.Driver"
}

TABLES = {
    "admissions_hourly", "admissions_daily",
    "waiting_department", "waiting_hourly",
    "waiting_alerts", "bed_occupancy"
}

def write_to_db(df, table):
    if table not in TABLES:
        raise ValueError("Invalid table name")

    if table == "bed_occupancy":
        df = df.withColumn("snapshot_time",col("snapshot_time").cast("timestamp"))

    stage = "_stage_" + table
    columns = ", ".join(df.columns)

    df.coalesce(1).write.jdbc(URL, stage, mode="overwrite", properties=PROPERTIES)

    jvm = df.sparkSession.sparkContext._jvm
    props = jvm.java.util.Properties()
    props.setProperty("user", PROPERTIES["user"])
    props.setProperty("password", PROPERTIES["password"])

    conn = jvm.org.postgresql.Driver().connect(URL, props)
    conn.setAutoCommit(False)

    try:
        stmt = conn.createStatement()
        stmt.executeUpdate(f"DELETE FROM {table}")
        stmt.executeUpdate(
            f"INSERT INTO {table} ({columns}) "
            f"SELECT {columns} FROM {stage}")
        stmt.executeUpdate(f"DROP TABLE {stage}")
        conn.commit()
    except Exception:
        conn.rollback()
        raise
    finally:
        conn.close()
    print(f"Saved successfully: {table}")