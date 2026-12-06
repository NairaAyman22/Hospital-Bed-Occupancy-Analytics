from pyspark.sql import SparkSession
from pyspark.sql.functions import(col, from_json, when, lit, to_json, struct, concat_ws)
from pyspark.sql.types import (StructType, StructField, StringType, IntegerType)
import admissions_analytics as admissions
import peak_time_analytics as peak_time
import occupancy_analytics as occupancy
import high_occupancy_detection as high_occupancy
import waiting_time_analytics as waiting

#configuration
BOOTSTRAP = "kafka:29092"
TOPIC = "hospital_clean"

HIGH_OCCUPANCY_THRESHOLD = 75

ALERT_TOPIC = "hospital_alerts"

#create Spark Session
spark = (
    SparkSession.builder
    .appName("Hospital_Shared_Consumer")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")
print("Spark Session Created Successfully!")

#define Json schema 
schema = StructType([
    StructField("event_id", StringType(), True),
    StructField("snapshot_id", StringType(), True),
    StructField("event_type", StringType(), True),
    StructField("patient_id", StringType(), True),
    StructField("department", StringType(), True),
    StructField("bed_id", StringType(), True),
    StructField("status", StringType(), True),
    StructField("timestamp", StringType(), True),
    StructField("wait_minutes", IntegerType(), True)
])

#read streaming data from Kafka topic
kafka_df = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# Convert Kafka messages to structured data
parsed_df = kafka_df.select(
    from_json(
        col("value").cast("string"), schema).alias("data"),
        col("topic"),
        col("partition"),
        col("offset")
)

structured_df = parsed_df.select(
    "data.*",
    "topic",
    "partition",
    "offset"
)

#identify the message type
classified_df = structured_df.withColumn(
    "message_type",
    when(col("snapshot_id").isNotNull(), "BED_STATUS")
    .when(col("event_type").isin("ADMIT", "DISCHARGE"), "ADMISSION")
    .when(col("event_type") == "WAITING","WAITING")
    .otherwise("UNKNOWN")
)
def process_batch(batch_df, batch_id):
    print(f"\nBatch: {batch_id}")

    #get only admission and discharge messages
    admission_events = (
        batch_df
        .filter(col("message_type") == "ADMISSION")
        .select(
            "event_id",
            "event_type",
            "patient_id",
            "department",
            "bed_id",
            "timestamp",
            "wait_minutes"
        )
        .dropDuplicates(["event_id"])
    )

    #clean the admission events
    cleaned_events = admissions.clean(admission_events)

    #hourly admissions and discharges
    hourly_result = admissions.analyze(cleaned_events, "hour")

    #display results
    print("Hourly Admissions and Discharges by Department:")
    hourly_result.show(50, truncate=False)

    #peak admissions per department
    peak_admissions = peak_time.find_peak_per_department( hourly_result, "hour", "admissions")

    #peak discharges per department
    peak_discharges = peak_time.find_peak_per_department(hourly_result, "hour", "discharges")

    #hospital peak admissions
    hospital_peak_admissions = peak_time.find_hospital_peak(hourly_result, "hour", "admissions")

    #hospital peak discharges
    hospital_peak_discharges = peak_time.find_hospital_peak(hourly_result, "hour", "discharges")

    print("Peak Admissions per Department:")
    peak_admissions.show(truncate=False)

    print("Peak Discharges per Department:")
    peak_discharges.show(truncate=False)

    print("Hospital Peak Admissions:")
    hospital_peak_admissions.show(truncate=False)

    print("Hospital Peak Discharges:")
    hospital_peak_discharges.show(truncate=False)

    #waiting time messages
    waiting_events = (batch_df
            .filter(col("message_type") == "WAITING")
            .select(
                "event_id",
                "event_type",
                "patient_id",
                "department",
                "bed_id",
                "timestamp",
                "wait_minutes"
            )
            .dropDuplicates(["event_id"])
        )
    #clean waiting events
    cleaned_waiting = waiting.clean(waiting_events)
    #waiting time analytics
    waiting_result = waiting.analyze(cleaned_waiting)
    
    #waiting time results
    print("Waiting Time Analytics by Department:")
    waiting_result.show(50, truncate=False)

# Get only bed status events
bed_stream = (
    classified_df
    .filter(col("message_type") == "BED_STATUS")
    .select(
        "event_id",
        "snapshot_id",
        "bed_id",
        "department",
        "status",
        "patient_id",
        "timestamp"
    )
)
#clean bed records
cleaned_bed_stream = occupancy.clean(bed_stream)

#occupancy aggregation
occupancy_stream_result = occupancy.analyze(
    cleaned_bed_stream,
    "department"
)

def process_occupancy_batch(batch_df, batch_id):

    print(f"\nOccupancy Batch: {batch_id}")
    print("Complete Snapshot Occupancy Results:")

    batch_df.orderBy(
        "snapshot_time",
        "department"
    ).show(50, truncate=False)

    #high occupancy
    occupancy_status = high_occupancy.detect_high_occupancy(batch_df,HIGH_OCCUPANCY_THRESHOLD)
    print("Occupancy Status:")
    occupancy_status.orderBy("department").show(50, truncate=False)

    #high occupancy alerts
    high_occupancy_alerts = (high_occupancy.get_high_occupancy_alerts(occupancy_status))
    print("High Occupancy Alerts:")
    high_occupancy_alerts.show(50, truncate=False)

    #alerts to kafka
    if high_occupancy_alerts.limit(1).count() > 0:
        alert_messages = high_occupancy_alerts.select(
            concat_ws(":", col("snapshot_id"), col("department")).alias("key"),
            to_json(
                struct(
                    col("snapshot_id"),
                    col("department"),
                    col("occupancy_status").alias("alert_type"),
                    col("occupied_beds"),
                    col("total_beds"),
                    col("maintenance_beds"),
                    col("usable_occupancy_pct"),
                    lit(HIGH_OCCUPANCY_THRESHOLD).alias("threshold_pct"),
                    col("snapshot_time")
                )
            ).alias("value")
        )
        (
            alert_messages
            .selectExpr(
                "CAST(key AS STRING) AS key",
                "CAST(value AS STRING) AS value"
            )
            .write
            .format("kafka")
            .option("kafka.bootstrap.servers", BOOTSTRAP)
            .option("topic", ALERT_TOPIC)
            .save()
        )
        print("High occupancy alerts created successfully!")
    else:
        print("No high occupancy alerts in this batch.")

#process
main_query = (
    classified_df
    .filter(col("message_type").isin("ADMISSION", "WAITING"))
    .writeStream
    .outputMode("append")
    .foreachBatch(process_batch)
    .option(
        "checkpointLocation",
        "/tmp/hospital_main_consumer_checkpoint_v2"
    )
    .start()
)
occupancy_query = (
    occupancy_stream_result
    .writeStream
    .outputMode("complete")
    .foreachBatch(process_occupancy_batch)
    .option(
        "checkpointLocation",
        "/tmp/hospital_occupancy_checkpoint_v2"
    )
    .trigger(processingTime="5 seconds")
    .start()
)
#wait for both queries
spark.streams.awaitAnyTermination()