from pyspark.sql import functions as F
from datetime import date
from src.utils.spark import get_spark

RAW_PATH = "data/raw/orders_csv/orders_20251213.csv"
BRONZE_PATH = "lakehouse/bronze/orders"

spark = get_spark("bronze_orders_ingest")

# 1) Read raw CSV files (no cleaning)
df_raw = (
    spark.read
    .option("header", True)
    .option("inferSchema", True)
    .option("mode", "PERMISSIVE")  # keep malformed rows
    .csv(RAW_PATH)
)

# 2) Add Bronze metadata ONLY
df_bronze = (
    df_raw
    .withColumn("ingest_ts", F.current_timestamp())
    .withColumn("source_file", F.lit(RAW_PATH))
    .withColumn("ingest_date", F.lit(date.today().isoformat()))
)

# 3) Append-only write (Bronze rule)
(
    df_bronze
    .write
    .format("parquet")
    .mode("append")
    .partitionBy("ingest_date")
    .save(BRONZE_PATH)
)

print("Bronze orders ingestion complete")

spark.stop()