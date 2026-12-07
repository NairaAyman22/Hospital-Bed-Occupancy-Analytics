import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from storage.db_writer import write_to_db

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, when, lit, to_json, struct, concat_ws
from pyspark.sql.types import StructType, StructField, StringType, IntegerType
from pyspark.sql import functions as F

import admissions_analytics as admissions
import occupancy_analytics as occupancy
import waiting_time_analytics as waiting
import peak_time_analytics as peak_time
import high_occupancy_detection as high_occupancy


# Configuration
BOOTSTRAP = "kafka:29092"
TOPIC = "hospital_clean"
ALERT_TOPIC = "hospital_alerts"
HIGH_OCCUPANCY_THRESHOLD = 75


# Spark Session
spark = (SparkSession.builder
         .appName("Hospital_Shared_Consumer")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())

spark.sparkContext.setLogLevel("WARN")
# Previously sent alerts
sent_alert_keys = {
    row.key for row in
    spark.read.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("subscribe", ALERT_TOPIC)
    .load().selectExpr("CAST(key AS STRING) AS key").distinct().collect()}

# Shared Schema
schema = StructType([
    StructField("event_id", StringType()),
    StructField("snapshot_id", StringType()),
    StructField("event_type", StringType()),
    StructField("patient_id", StringType()),
    StructField("department", StringType()),
    StructField("bed_id", StringType()),
    StructField("status", StringType()),
    StructField("timestamp", StringType()),
    StructField("wait_minutes", IntegerType())
])


# Read Kafka Stream
kafka_df = (spark.readStream
            .format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("subscribe", TOPIC)
            .option("startingOffsets", "earliest")
            .load())

df = (kafka_df
      .select(from_json(col("value").cast("string"), schema).alias("data"))
      .select("data.*"))


# Classify Events
admission_events = df.filter(col("event_type").isin("ADMIT", "DISCHARGE"))
waiting_events = df.filter(col("event_type") == "WAITING")

bed_events = (df.filter(col("snapshot_id").isNotNull())
              .select("event_id", "snapshot_id", "bed_id",
                      "department", "status", "patient_id", "timestamp"))


# Cumulative Analytics
cleaned_admissions = (admissions.clean(admission_events)
    .filter("is_valid AND event_id IS NOT NULL").dropDuplicates(["event_id"]))

hourly_result = admissions.analyze(cleaned_admissions, "hour")
daily_result = admissions.analyze(cleaned_admissions, "daily")

cleaned_waiting = (waiting.clean(waiting_events).filter("event_id IS NOT NULL").dropDuplicates(["event_id"]))

waiting_result = waiting.analyze(cleaned_waiting)
waiting_hourly = waiting.analyze(cleaned_waiting, "hour")
waiting_alerts = waiting.analyze(cleaned_waiting, "alerts")

occupancy_result = occupancy.analyze(occupancy.clean(bed_events), "department")


# Admissions and Peak Time
def process_admissions(batch_df, batch_id):
    print(f"\nAdmissions Batch: {batch_id}")
    batch_df.show(50, truncate=False)

    for metric in ["admissions", "discharges"]:
        print(f"Peak {metric} per Department:")
        peak_time.find_peak_per_department(batch_df, "hour", metric).show()

        print(f"Hospital Peak {metric}:")
        peak_time.find_hospital_peak(batch_df, "hour", metric).show()
    write_to_db(batch_df, "admissions_hourly")

def process_daily(batch_df, batch_id):
    print(f"\nDaily Analytics Batch: {batch_id}")
    batch_df.show(50, truncate=False)

    weekday = batch_df.groupBy(
        F.dayofweek("day").alias("weekday_num"),F.date_format("day", "E").alias("weekday"),
        "department").agg(F.sum("admissions").alias("admissions"),F.sum("discharges").alias("discharges"))

    print("Weekday Analytics:")
    weekday.orderBy("weekday_num", "department").show()

    for metric in ["admissions", "discharges"]:
        print(f"Peak Weekday {metric}:")
        peak_time.find_peak_per_department(weekday, "weekday", metric).show()

        print(f"Hospital Peak Weekday {metric}:")
        peak_time.find_hospital_peak(weekday, "weekday", metric).show()
    write_to_db(batch_df, "admissions_daily")

# Waiting Time
def process_waiting(batch_df, batch_id):
    print(f"\nWaiting Time Batch: {batch_id}")
    batch_df.show(50, truncate=False)
    if "hour" in batch_df.columns:
        table = "waiting_hourly"
    elif "long_waits" in batch_df.columns:
        table = "waiting_alerts"
    else:
        table = "waiting_department"
    write_to_db(batch_df, table)   


# Occupancy and Alerts
def process_occupancy(batch_df, batch_id):
    print(f"\nOccupancy Batch: {batch_id}")
    batch_df.orderBy("snapshot_time", "department").show(50, truncate=False)

    status = high_occupancy.detect_high_occupancy(
        batch_df, HIGH_OCCUPANCY_THRESHOLD
    )
    write_to_db(
    status.withColumn("threshold_pct", lit(HIGH_OCCUPANCY_THRESHOLD)),"bed_occupancy")

    alerts = high_occupancy.get_high_occupancy_alerts(status)

    print("Occupancy Status:")
    status.show(50, truncate=False)

    print("High Occupancy Alerts:")
    alerts.show(50, truncate=False)

    messages = alerts.select(
        concat_ws(":", col("snapshot_id"), col("department")).alias("key"),
        to_json(struct(
            "snapshot_id", "department",
            col("occupancy_status").alias("alert_type"),
            "occupied_beds", "total_beds", "maintenance_beds",
            "usable_occupancy_pct",
            lit(HIGH_OCCUPANCY_THRESHOLD).alias("threshold_pct"),
            "snapshot_time"
        )).alias("value")
    )

    if sent_alert_keys:
        messages = messages.filter(~col("key").isin(list(sent_alert_keys)))

    new_keys = [row.key for row in messages.select("key").collect()]

    if new_keys:
        (messages.write.format("kafka").option("kafka.bootstrap.servers", BOOTSTRAP).option("topic", ALERT_TOPIC).save())
        sent_alert_keys.update(new_keys)


# Shared Streaming Query
def start_query(df, callback, checkpoint):
    return (df.writeStream
            .outputMode("complete")
            .foreachBatch(callback)
            .option("checkpointLocation", checkpoint + "_db")
            .trigger(processingTime="5 seconds")
            .start())

# Start Queries
admissions_query = start_query(
    hourly_result, process_admissions,"/tmp/hospital_admissions_checkpoint_v4")

waiting_query = start_query(
    waiting_result, process_waiting,"/tmp/hospital_waiting_checkpoint_v4")

occupancy_query = start_query(
    occupancy_result, process_occupancy,"/tmp/hospital_occupancy_checkpoint_v2")

daily_query = start_query(
    daily_result, process_daily,"/tmp/hospital_daily_checkpoint_v1")

waiting_hourly_query = start_query(
    waiting_hourly, process_waiting,"/tmp/hospital_waiting_hourly_checkpoint_v1")

waiting_alerts_query = start_query(
    waiting_alerts, process_waiting,"/tmp/hospital_waiting_alerts_checkpoint_v1")

spark.streams.awaitAnyTermination()