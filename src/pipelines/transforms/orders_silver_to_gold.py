from pyspark.sql import functions as F
from src.utils.spark import get_spark

SILVER_PATH = "lakehouse/silver/orders"
GOLD_PATH = "lakehouse/gold/fact_orders"

spark = get_spark("gold_orders_transform")

# 1) Read Silver
df_silver = spark.read.parquet(SILVER_PATH)

# 2) Keep only valid records
df_valid = df_silver.filter(F.col("is_valid") == True)

# 3) Derive business columns
df_gold = (
    df_valid
    .withColumn("order_date", F.to_date("order_ts"))
    .select(
        "order_id",
        "customer_id",
        "order_date",
        "status",
        "total_amount",
        "currency",
        "ingest_date"
    )
)

# 4) Write Gold (deterministic overwrite)
(
    df_gold
    .write
    .format("parquet")
    .mode("overwrite")
    .save(GOLD_PATH)
)

print("Gold fact_orders transformation complete")

spark.stop()
