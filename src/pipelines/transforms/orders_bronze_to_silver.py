from pyspark.sql import functions as F
from pyspark.sql.window import Window
from src.utils.spark import get_spark

BRONZE_PATH = "lakehouse/bronze/orders"
SILVER_PATH = "lakehouse/silver/orders"

spark = get_spark("silver_orders_transform")

# 1) Read Bronze
df_bronze = spark.read.parquet(BRONZE_PATH)

# 2) Cast types (Silver responsibility)
df_typed = (
    df_bronze
    .withColumn("order_ts", F.to_timestamp("order_ts"))
    .withColumn("updated_at", F.to_timestamp("updated_at"))
    .withColumn("total_amount", F.col("total_amount").cast("decimal(12,2)"))
)

# 3) Deduplicate (latest record wins)
window_spec = (
    Window
    .partitionBy("order_id")
    .orderBy(F.col("updated_at").desc())
)

df_deduped = (
    df_typed
    .withColumn("row_num", F.row_number().over(window_spec))
    .filter(F.col("row_num") == 1)
    .drop("row_num")
)

# 4) Data quality rules (simple but explicit)
df_silver = (
    df_deduped
    .withColumn(
        "is_valid",
        F.when(
            F.col("order_id").isNotNull() &
            F.col("customer_id").isNotNull() &
            F.col("order_ts").isNotNull() &
            F.col("total_amount").isNotNull(),
            F.lit(True)
        ).otherwise(F.lit(False))
    )
    .withColumn(
        "dq_reason",
        F.when(F.col("order_id").isNull(), F.lit("missing_order_id"))
         .when(F.col("customer_id").isNull(), F.lit("missing_customer_id"))
         .when(F.col("order_ts").isNull(), F.lit("invalid_order_ts"))
         .when(F.col("total_amount").isNull(), F.lit("invalid_total_amount"))
         .otherwise(F.lit(None))
    )
)

# 5) Write Silver (overwrite is OK — deterministic)
(
    df_silver
    .write
    .format("parquet")
    .mode("overwrite")
    .save(SILVER_PATH)
)

print("Silver orders transformation complete")

spark.stop()