import argparse

from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, StructField, StructType

EXPECTED_BEDS = {
    "ICU": 207,
    "ER": 25,
    "OPD": 43,
    "SURGERY": 30
}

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
    records = (records
               .withColumn("department", F.upper(F.trim("department")))
               .withColumn("status", F.upper(F.trim("status")))
               .withColumn("ts", F.to_timestamp("timestamp")))
    valid = (
        F.col("event_id").isNotNull()
        & F.col("snapshot_id").isNotNull()
        & F.col("bed_id").rlike("^(ICU|ER|SURGERY|OPD)-[0-9]{3}$")
        & F.col("department").isin("ICU", "ER", "SURGERY", "OPD")
        & (F.split(F.col("bed_id"), "-").getItem(0) == F.col("department"))
        & F.col("status").isin("OCCUPIED", "AVAILABLE", "MAINTENANCE")
        & F.col("ts").isNotNull()
        & ((F.col("status") == "OCCUPIED") == F.col("patient_id").isNotNull())
    )
    return (records
            .withColumn("is_snapshot", F.col("snapshot_id").isNotNull())
            .withColumn("is_valid", F.coalesce(valid, F.lit(False))))


def analyze(records, analysis):
    if analysis == "quality":
        return records.filter("is_snapshot").groupBy("is_valid").count()

    valid = records.filter("is_valid").dropDuplicates(
        ["snapshot_id", "bed_id"]
    )

    result = valid.groupBy("snapshot_id", "department").agg(
        F.min("ts").alias("snap_ts"),
        F.count("bed_id").alias("total_beds"),
        F.sum(
            F.when(F.col("status") == "OCCUPIED", 1).otherwise(0)
        ).alias("occupied_beds"),
        F.sum(
            F.when(F.col("status") == "AVAILABLE", 1).otherwise(0)
        ).alias("available_beds"),
        F.sum(
            F.when(F.col("status") == "MAINTENANCE", 1).otherwise(0)
        ).alias("maintenance_beds"),
    )

    capacity_df = valid.sparkSession.createDataFrame(
        [
            (department, capacity)
            for department, capacity in EXPECTED_BEDS.items()
        ],
        ["department", "expected_beds"]
    )

    result = (
        result
        .join(capacity_df, on="department", how="inner")
        .filter(F.col("total_beds") == F.col("expected_beds"))
        .drop("expected_beds")
    )

    return (
        result
        .withColumn("snapshot_date", F.to_date("snap_ts"))
        .withColumn(
            "snapshot_time",
            F.date_format("snap_ts", "yyyy-MM-dd HH:mm:ss")
        )
        .withColumn(
            "occupancy_rate_pct",
            F.when(
                F.col("total_beds") > 0,
                F.round(
                    F.col("occupied_beds") * 100.0 / F.col("total_beds"), 2
                )
            ).otherwise(F.lit(0.0))
        )
        .withColumn(
            "usable_occupancy_pct",
            F.when(
                F.col("total_beds") - F.col("maintenance_beds") > 0,
                F.round(
                    F.col("occupied_beds") * 100.0 /
                    (F.col("total_beds") - F.col("maintenance_beds")), 2
                )
            ).otherwise(F.lit(0.0))
        )
        .drop("snap_ts")
    )


def finish(result, analysis):
    if analysis == "latest":
        newest_first = Window.partitionBy("department").orderBy(F.col("snapshot_time").desc())
        return (result.withColumn("rank", F.row_number().over(newest_first))
                      .filter("rank = 1")
                      .drop("rank")
                      .orderBy("department"))
    if analysis == "department":
        return result.orderBy("snapshot_time", "department")
    return result


def main():
    parser = argparse.ArgumentParser(
        description="Calculate bed capacity, occupancy, and availability from full snapshots")
    parser.add_argument("--analysis", choices=["department", "latest", "quality"],
                        default="department")
    parser.add_argument("--topic", default="hospital_raw")
    parser.add_argument("--bootstrap", default="localhost:9092",
                        help="Use kafka:29092 when running inside Docker")
    parser.add_argument("--file", help="Read a JSON-lines file instead of Kafka")
    args = parser.parse_args()

    spark = (SparkSession.builder.appName("BedOccupancyAnalytics")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if args.file:
        records = clean(spark.read.schema(SCHEMA).json(args.file))
        result = finish(analyze(records, args.analysis), args.analysis)
        result.show(100, truncate=False)
        spark.stop()
        return

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "earliest")
           .load())

    records = clean(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("r"))
                       .select("r.*"))
    result = analyze(records, args.analysis)

    def show_batch(batch_df, batch_id):
        finish(batch_df, args.analysis).show(100, truncate=False)

    (result.writeStream
     .outputMode("complete")
     .foreachBatch(show_batch)
     .trigger(processingTime="5 seconds")
     .start().awaitTermination())


if __name__ == "__main__":
    main()