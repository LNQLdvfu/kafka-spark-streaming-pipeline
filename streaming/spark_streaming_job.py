from pyspark.sql import SparkSession, functions as F
from schema import transaction_schema
from dotenv import load_dotenv
import os
import sys

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

load_dotenv()  # đọc file .env ở thư mục gốc project

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "transactions"
CHECKPOINT_DIR = "../checkpoints/revenue_by_window"

PG_HOST = "localhost"
PG_PORT = os.getenv("POSTGRES_PORT", "5433")
PG_DB = os.getenv("POSTGRES_DB", "streaming_db")
PG_USER = os.getenv("POSTGRES_USER")
PG_PASSWORD = os.getenv("POSTGRES_PASSWORD")

PG_URL = f"jdbc:postgresql://{PG_HOST}:{PG_PORT}/{PG_DB}"
PG_PROPERTIES = {
    "user": PG_USER,
    "password": PG_PASSWORD,
    "driver": "org.postgresql.Driver",
}


def get_spark_session() -> SparkSession:
    return (
        SparkSession.builder
        .appName("KafkaSparkStreamingPipeline")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.0,"
            "org.postgresql:postgresql:42.7.1",
        )
        .getOrCreate()
    )


def read_kafka_stream(spark: SparkSession):
    raw = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC)
        .option("startingOffsets", "latest")
        .load()
    )

    parsed = (
        raw.selectExpr("CAST(value AS STRING) as json_str")
        .select(F.from_json("json_str", transaction_schema).alias("data"))
        .select("data.*")
    )
    return parsed


def apply_windowed_aggregation(df):
    return (
        df.withWatermark("timestamp", "10 minutes")
        .groupBy(
            F.window("timestamp", "5 minutes").alias("window"),
            "region",
        )
        .agg(
            F.sum("amount").alias("total_revenue"),
            F.count("*").alias("txn_count"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "region",
            "total_revenue",
            "txn_count",
        )
    )


def write_batch_to_postgres(batch_df, batch_id: int):
    """foreachBatch: mỗi micro-batch ghi UPSERT vào Postgres qua staging table."""
    if batch_df.rdd.isEmpty():
        return

    print(f"[batch {batch_id}] Ghi {batch_df.count()} dòng vào Postgres...")

    (
        batch_df.write
        .format("jdbc")
        .option("url", PG_URL)
        .option("dbtable", "revenue_staging")
        .option("user", PG_PROPERTIES["user"])
        .option("password", PG_PROPERTIES["password"])
        .option("driver", PG_PROPERTIES["driver"])
        .mode("overwrite")
        .save()
    )

    merge_sql = """
        INSERT INTO revenue_by_window (window_start, window_end, region, total_revenue, txn_count, updated_at)
        SELECT window_start, window_end, region, total_revenue, txn_count, NOW()
        FROM revenue_staging
        ON CONFLICT (window_start, region)
        DO UPDATE SET
            total_revenue = EXCLUDED.total_revenue,
            txn_count = EXCLUDED.txn_count,
            updated_at = NOW();
    """
    run_sql_on_postgres(merge_sql)


def run_sql_on_postgres(sql: str):
    import psycopg2
    conn = psycopg2.connect(
        host=PG_HOST, port=PG_PORT, dbname=PG_DB,
        user=PG_USER, password=PG_PASSWORD,
    )
    try:
        with conn.cursor() as cur:
            cur.execute(sql)
        conn.commit()
    finally:
        conn.close()


def main():
    spark = get_spark_session()
    spark.sparkContext.setLogLevel("WARN")

    parsed_stream = read_kafka_stream(spark)
    windowed = apply_windowed_aggregation(parsed_stream)

    query = (
        windowed.writeStream
        .foreachBatch(write_batch_to_postgres)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .trigger(processingTime="30 seconds")
        .outputMode("update")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()