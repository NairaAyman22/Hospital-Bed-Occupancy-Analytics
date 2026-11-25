
import argparse
import tempfile

from pyspark.sql import SparkSession, DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType


EVENT_SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),   
    StructField("patient_id", StringType()),
    StructField("department", StringType()),    
    StructField("bed_id", StringType()),
    StructField("timestamp", StringType()),     
    StructField("wait_minutes", IntegerType()),
])

VALID_DEPTS = ["ICU", "ER", "SURGERY"]
VALID_TYPES = ["ADMIT", "DISCHARGE", "WAITING"]


def parse_and_flag(df: DataFrame) -> DataFrame:
   
    out = (
        df
        
        .withColumn("department", F.upper(F.trim(F.col("department"))))
        .withColumn("event_type", F.upper(F.trim(F.col("event_type"))))
       
        .withColumn("event_ts", F.expr("try_to_timestamp(`timestamp`)"))
    )
    valid = (
        F.col("department").isin(VALID_DEPTS)
        & F.col("event_type").isin(VALID_TYPES)
        & F.col("event_ts").isNotNull()
        & F.col("patient_id").isNotNull() & (F.trim(F.col("patient_id")) != "")
        & F.col("wait_minutes").isNotNull() & (F.col("wait_minutes") >= 0)
    )
    return out.withColumn("is_valid", valid)


def clean_admissions_discharges(parsed: DataFrame) -> DataFrame:
    
    return (
        parsed
        .filter(F.col("is_valid") & F.col("event_type").isin("ADMIT", "DISCHARGE"))
        .select("event_id", "event_type", "patient_id", "department", "event_ts")
        .withColumn("hour_of_day", F.hour("event_ts"))
        .withColumn("dow_num", F.dayofweek("event_ts"))                  
        .withColumn("dow_name", F.date_format("event_ts", "E"))          
    )



def _counts():
    admits = F.sum(F.when(F.col("event_type") == "ADMIT", 1).otherwise(0))
    discharges = F.sum(F.when(F.col("event_type") == "DISCHARGE", 1).otherwise(0))
    return admits, discharges


def daily_stats(events: DataFrame, use_watermark: bool) -> DataFrame:
    if use_watermark:
        events = events.withWatermark("event_ts", "1 day")
    admits, discharges = _counts()
    return (
        events.groupBy(F.window("event_ts", "1 day").alias("day"), "department")
        .agg(admits.alias("admissions"), discharges.alias("discharges"))
        .withColumn("net_change", F.col("admissions") - F.col("discharges"))
        .select(F.col("day.start").alias("day_start"), "department",
                "admissions", "discharges", "net_change")
    )


def hourly_stats(events: DataFrame) -> DataFrame:
    admits, discharges = _counts()
    return (
        events.groupBy("department", "hour_of_day")
        .agg(admits.alias("admissions"), discharges.alias("discharges"))
        .withColumn("total_events", F.col("admissions") + F.col("discharges"))
    )


def weekday_stats(events: DataFrame) -> DataFrame:
    admits, discharges = _counts()
    return (
        events.groupBy("department", "dow_num", "dow_name")
        .agg(admits.alias("admissions"), discharges.alias("discharges"))
        .withColumn("total_events", F.col("admissions") + F.col("discharges"))
    )


def quality_stats(parsed: DataFrame) -> DataFrame:
    return parsed.groupBy("is_valid").agg(F.count("*").alias("events"))


def build_spark(app_name: str) -> SparkSession:
    spark = (SparkSession.builder.appName(app_name)
             .config("spark.sql.shuffle.partitions", "4")   
             .config("spark.sql.session.timeZone", "UTC")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def run_from_file(spark, path):

    raw = spark.read.schema(EVENT_SCHEMA).json(path)
    parsed = parse_and_flag(raw)
    events = clean_admissions_discharges(parsed)

    print("\n quality ")
    quality_stats(parsed).show()
    print("\ndaily ")
    daily_stats(events, use_watermark=False).orderBy("day_start", "department").show(15, False)
    print("\n by_hour ")
    hourly_stats(events).filter("department = 'ER'").orderBy("hour_of_day").show(24, False)
    print("by_dow")
    weekday_stats(events).orderBy("department", "dow_num").show(21, False)
    print("the top 5 hours (all departments) ")
    (hourly_stats(events).groupBy("hour_of_day").agg(F.sum("total_events").alias("total"))
     .orderBy(F.desc("total")).show(5, False))


def run_stream(spark, args):
    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", args.starting_offsets)
           .option("failOnDataLoss", "false")
           .load())

    parsed = parse_and_flag(
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e")).select("e.*"))
    events = clean_admissions_discharges(parsed)

    base = tempfile.mkdtemp(prefix="spark_ckpt_")     
    def start(name, df, mode):
        return (df.writeStream.queryName(name).outputMode(mode).format("console")
                .option("truncate", False).option("numRows", 30)
                .option("checkpointLocation", f"{base}/{name}")
                .trigger(processingTime=f"{args.trigger_seconds} seconds").start())


    queries = []
    for q in args.only or ["daily", "by_hour", "by_dow", "quality"]:
        if q == "daily":
            queries.append(start("daily", daily_stats(events, use_watermark=True), "update"))
        elif q == "by_hour":
            queries.append(start("by_hour", hourly_stats(events), "complete"))
        elif q == "by_dow":
            queries.append(start("by_dow", weekday_stats(events), "complete"))
        elif q == "quality":
            queries.append(start("quality", quality_stats(parsed), "complete"))
    spark.streams.awaitAnyTermination()


def main():
    ap = argparse.ArgumentParser(description="Admission/Discharge analytics (Spark Structured Streaming)")
    ap.add_argument("--bootstrap", default="localhost:9092", help="Kafka bootstrap servers")
    ap.add_argument("--topic", default="hospital_raw", help="Kafka topic name")
    ap.add_argument("--starting-offsets", default="earliest", choices=["earliest", "latest"])
    ap.add_argument("--trigger-seconds", type=int, default=5)
    ap.add_argument("--only", nargs="+", choices=["daily", "by_hour", "by_dow", "quality"],
                    help="run only the specified analytics (default: all)")
    ap.add_argument("--from-file", help="run analytics on a static JSON file instead of streaming from Kafka")
    args = ap.parse_args()

    spark = build_spark("AdmissionDischargeAnalytics")
    if args.from_file:
        run_from_file(spark, args.from_file)
    else:
        run_stream(spark, args)


if __name__ == "__main__":
    main()
