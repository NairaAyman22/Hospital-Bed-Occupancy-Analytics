import argparse
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

SCHEMA = StructType([
    StructField("event_id", StringType()),
    StructField("event_type", StringType()),
    StructField("patient_id", StringType()),
    StructField("department", StringType()),
    StructField("bed_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("wait_minutes", IntegerType()),
])

VALID_DEPARTMENTS = ("ICU", "ER", "SURGERY", "OPD")

def read_events_file(spark, path):
 
    with open(path, encoding="utf-8") as f:
        is_array = f.read(50).lstrip().startswith("[")
    return spark.read.schema(SCHEMA).option("multiLine", is_array).json(path)

def clean(events):
    events = (events
              .withColumn("department", F.upper(F.trim("department")))  
              .withColumn("ts", F.expr("try_to_timestamp(`timestamp`)"))) 
    is_valid = (
        F.col("department").isin(*VALID_DEPARTMENTS)
        & F.col("event_type").isin("ADMIT", "DISCHARGE", "WAITING")
        & F.col("ts").isNotNull()
        & F.col("patient_id").isNotNull()
        & (F.col("wait_minutes") >= 0)
    )
    return events.withColumn("is_valid", is_valid)

def analyze(events, name):
    if name == "quality":
        return events.groupBy("is_valid").count()

    ok = events.filter("is_valid AND event_type IN ('ADMIT', 'DISCHARGE')")   
    admissions = F.sum(F.when(F.col("event_type") == "ADMIT", 1).otherwise(0)).alias("admissions")
    discharges = F.sum(F.when(F.col("event_type") == "DISCHARGE", 1).otherwise(0)).alias("discharges")

    if name == "daily":
        by = [F.to_date("ts").alias("day"), "department"]
        order = ["day", "department"]
    elif name == "hour":
        by = [F.hour("ts").alias("hour"), "department"]
        order = ["hour", "department"]
    else:  
        by = [F.dayofweek("ts").alias("weekday_num"), F.date_format("ts", "E").alias("weekday"), "department"]
        order = ["weekday_num", "department"]

    return ok.groupBy(*by).agg(admissions, discharges).orderBy(*order)

def main():
    ap = argparse.ArgumentParser(description="Admission/Discharge analytics")
    ap.add_argument("--analysis", choices=["daily", "hour", "weekday", "quality"], default="daily")
    ap.add_argument("--topic", default="hospital_raw", help=" topic name")
    ap.add_argument("--bootstrap", default="localhost:9092", help=" into Docker: kafka:29092")
    ap.add_argument("--file", help="test from a file instead of Kafka (JSON lines)")
    args = ap.parse_args()

    if args.analysis == "hour":
        print("!!: hour of day is SIMULATED")

    spark = (SparkSession.builder.appName("AdmissionsAnalytics")
             .config("spark.sql.shuffle.partitions", "4")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")

    if args.file:                                       
        events = clean(read_events_file(spark, args.file))
        analyze(events, args.analysis).show(60, truncate=False)
        return

    raw = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", args.bootstrap)
           .option("subscribe", args.topic)
           .option("startingOffsets", "earliest")
           .load())
    events = clean(raw.select(F.from_json(F.col("value").cast("string"), SCHEMA).alias("e")).select("e.*"))

    (analyze(events, args.analysis).writeStream
        .outputMode("complete")         
        .format("console")
        .option("truncate", False)
        .option("numRows", 60)
        .trigger(processingTime="5 seconds")
        .start()
        .awaitTermination())

if __name__ == "__main__":
    main()
