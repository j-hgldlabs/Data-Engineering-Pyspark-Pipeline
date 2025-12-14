from pyspark.sql import SparkSession
import os

def get_spark(app_name="local_lakehouse"):
    postgres_jar_path = os.getenv("POSTGRES_JAR_PATH", "{path_to_jar}/jars/postgresql-42.7.3.jar")

    spark = (
        SparkSession.builder
        .master("local[*]")
        .appName(app_name)
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.jars", postgres_jar_path)
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")
    return spark