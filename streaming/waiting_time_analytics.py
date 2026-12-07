from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import StructType, StringType, IntegerType

BOOTSTRAP = "kafka:29092"      
TOPIC = "hospital_clean"          
ANALYSIS = "department"
THRESHOLD = 60                   
TEST_FILE = None               

schema = (StructType()
          .add("event_id", StringType())
          .add("event_type", StringType())
          .add("patient_id", StringType())
          .add("department", StringType())
          .add("bed_id", StringType())
          .add("timestamp", StringType())
          .add("wait_minutes", IntegerType()))


def clean(df):
    df = df.withColumn("department", upper(trim(col("department"))))
    df = df.withColumn("ts", to_timestamp(col("timestamp")))
    return df.filter(
        (col("event_type") == "WAITING")
        & col("department").isin("ICU", "ER", "OPD")
        & col("ts").isNotNull()
        & col("patient_id").isNotNull()
        & col("wait_minutes").between(0, 240)
    )


def analyze(df, analysis=ANALYSIS):
    if analysis == "hour":
        return (df.groupBy(hour("ts").alias("hour"), "department")
                  .agg(count("*").alias("patients"),
                       round(avg("wait_minutes"), 1).alias("avg_wait"))
                  .orderBy("hour", "department"))

    if analysis == "alerts":
        long_wait = sum(when(col("wait_minutes") > THRESHOLD, 1).otherwise(0))
        return (df.groupBy("department")
                  .agg(count("*").alias("patients"),
                       long_wait.alias("long_waits"),
                       round(long_wait * 100.0 / count("*"), 1).alias("long_wait_percent"))
                  .withColumn("alert", when(col("long_wait_percent") >= 10, "NEEDS MORE STAFF")
                                       .otherwise("OK"))
                  .orderBy("department"))

    return (df.groupBy("department")
              .agg(count("*").alias("patients"),
                   round(avg("wait_minutes"), 1).alias("avg_wait"),
                   min("wait_minutes").alias("min_wait"),
                   max("wait_minutes").alias("max_wait"))
              .orderBy("department"))


def main():
    spark = SparkSession.builder.appName("WaitingTimeAnalytics").getOrCreate()
    spark.sparkContext.setLogLevel("WARN")

    if TEST_FILE:
        df = spark.read.schema(schema).json(TEST_FILE)
        analyze(clean(df)).show(truncate=False)
        return

    df = (spark.readStream
          .format("kafka")
          .option("kafka.bootstrap.servers", BOOTSTRAP)
          .option("subscribe", TOPIC)
          .option("startingOffsets", "earliest")
          .load()
          .select(from_json(col("value").cast("string"), schema).alias("data"))
          .select("data.*"))

    query = (analyze(clean(df)).writeStream
             .outputMode("complete")
             .format("console")
             .option("truncate", False)
             .start())

    query.awaitTermination()


if __name__ == "__main__":
    main()
