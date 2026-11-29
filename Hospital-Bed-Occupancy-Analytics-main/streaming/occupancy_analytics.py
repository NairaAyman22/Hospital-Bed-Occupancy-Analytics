"""Calculate bed capacity, occupancy, and availability from full snapshots."""
import argparse

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType


SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("snapshot_id", StringType()),
    StructField("bed_id", StringType()),
    StructField("department", StringType()),
    StructField("status", StringType()),
    StructField("patient_id", StringType()),
    StructField("timestamp", StringType()),
])


def clean(records):
    """Normalize fields and mark records that satisfy the bed data contract."""
    records = (records
               .withColumn("department", F.upper(F.trim("department")))
               .withColumn("status", F.upper(F.trim("status")))
               .withColumn("ts", F.to_timestamp("timestamp")))
    valid = (
        F.col("event_id").isNotNull()
        & F.col("snapshot_id").isNotNull()
        & F.col("bed_id").rlike("^(ICU|ER|SURGERY)-[0-9]{3}$")
        & F.col("department").isin("ICU", "ER", "SURGERY")
        & (F.split(F.col("bed_id"), "-").getItem(0) == F.col("department"))
        & F.col("status").isin("OCCUPIED", "AVAILABLE", "MAINTENANCE")
        & F.col("ts").isNotNull()
        & ((F.col("status") == "OCCUPIED") == F.col("patient_id").isNotNull())
    )
    return records.withColumn("is_valid", valid)


def analyze(records, analysis="department"):
    """Aggregate records by snapshot so repeated snapshots never double-count beds."""
    if analysis == "quality":
        return records.groupBy("is_valid").count()

    valid = records.filter("is_valid")
    grouped = valid.groupBy(
        "snapshot_id", F.to_date("ts").alias("snapshot_date"),
        F.date_format("ts", "yyyy-MM-dd HH:mm:ss").alias("snapshot_time"),
        "department",
    )
    return (grouped.agg(
        F.count("bed_id").alias("total_beds"),
        F.sum(F.when(F.col("status") == "OCCUPIED", 1).otherwise(0)).alias("occupied_beds"),
        F.sum(F.when(F.col("status") == "AVAILABLE", 1).otherwise(0)).alias("available_beds"),
        F.sum(F.when(F.col("status") == "MAINTENANCE", 1).otherwise(0)).alias("maintenance_beds"),
    )
    .withColumn("occupancy_rate_pct",
                F.when(F.col("total_beds") > 0,
                       F.round(F.col("occupied_beds") * 100.0 / F.col("total_beds"), 2))
                .otherwise(F.lit(0.0)))
    .orderBy("snapshot_time", "department"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--analysis", choices=["department", "quality"], default="department")
    parser.add_argument("--topic", default="hospital_raw")
    parser.add_argument("--bootstrap", default="localhost:9092",
                        help="Use kafka:29092 when running inside Docker")
    parser.add_argument("--file", help="Read newline-delimited JSON instead of Kafka")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("BedOccupancyAnalytics")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if args.file:
        records = clean(spark.read.schema(SCHEMA).json(args.file))
        analyze(records, args.analysis).show(100, truncate=False)
        spark.stop()
        return

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "earliest")
           .load())
    records = clean(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
                    .select("r.*"))
    (analyze(records, args.analysis).writeStream
     .outputMode("complete")
     .format("console")
     .option("truncate", False)
     .option("numRows", 100)
     .trigger(processingTime="5 seconds")
     .start().awaitTermination())


if __name__ == "__main__":
    main()
