import os
from src.utils.spark import get_spark
from pyspark.sql import SparkSession
from dotenv import load_dotenv

load_dotenv()

GOLD_PATH = "lakehouse/gold/fact_orders"

PG_URL = (
    f"jdbc:postgresql://{os.getenv('PG_HOST')}:"
    f"{os.getenv('PG_PORT')}/"
    f"{os.getenv('PG_DB')}"
)
PG_TABLE="analytics.fact_orders"

spark = get_spark("publish_fact_orders_to_postgres")

# 1) Read Gold
df_gold = spark.read.parquet(GOLD_PATH)

(
    df_gold
    .write
    .format("jdbc")
    .option("url", PG_URL)
    .option("dbtable", PG_TABLE)
    .option("user", os.getenv("PG_USER", "postgres"))
    .option("password", os.getenv("PG_PASSWORD", "password"))
    .option("driver", "org.postgresql.Driver")
    .mode("overwrite")  # overwrite for idempotency
    .save()
)

print("Published fact_orders to Postgres")
spark.stop()
