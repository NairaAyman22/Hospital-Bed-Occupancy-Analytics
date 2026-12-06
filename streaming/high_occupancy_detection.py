
from pyspark.sql import functions as F

#departments with high occupancy
def detect_high_occupancy(occupancy_df, threshold):
    result_df = occupancy_df.withColumn(
        "occupancy_status",
        F.when(
            F.col("usable_occupancy_pct") >= threshold,
            "HIGH_OCCUPANCY"
        ).otherwise("NORMAL")
    )
    return result_df

#high occupancy alerts
def get_high_occupancy_alerts(result_df):
    alerts_df = result_df.filter(F.col("occupancy_status") == "HIGH_OCCUPANCY")
    return alerts_df