from pyspark.sql import functions as F
from pyspark.sql.window import Window

#Find peak hour/day for each department
def find_peak_per_department(analytics_df, period, metric):
    peak_window = (Window
        .partitionBy("department")
        .orderBy(F.col(metric).desc())
    )
    result = (analytics_df
        .filter(F.col(metric) > 0)
        .withColumn(
            "peak_rank",
            F.dense_rank().over(peak_window)
        )
        .filter(F.col("peak_rank") == 1)
        .drop("peak_rank")
        .orderBy("department", period)
    )
    return result

#Find peak hour/day for the whole hospital
def find_hospital_peak(analytics_df, period, metric):
    hospital_df = (analytics_df
        .groupBy(period)
        .agg(
            F.sum("admissions").alias("admissions"),
            F.sum("discharges").alias("discharges")
        )
        .filter(F.col(metric) > 0)
    )
    max_value = hospital_df.agg(
        F.max(metric).alias("max_value")
    )
    result = (hospital_df
        .crossJoin(max_value)
        .filter(F.col(metric) == F.col("max_value"))
        .drop("max_value")
        .orderBy(period)
    )
    return result