import sys
import logging
import argparse
from pathlib import Path

from pyspark.sql.functions import hour, col, count, sum, avg, to_date, year, month

# Allow importing modules from the src/folder 
sys.path.append(str(Path(__file__).resolve().parent.parent)) 

from common.spark_session import get_spark_session
from common.minio_client import get_minio_client

# --- Logging configuration --- 
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__) 

# --- Constants ---
SILVER_BUCKET = "s3a://silver"
GOLD_BUCKET = "s3a://gold"



def read_silver(spark, year: str, month: str):
    """Read one month if cleaned data from the silver layer in MinIO."""
    file_path = f"{SILVER_BUCKET}/yellow_tripdata_{year}-{month}.parquet"
    logger.info(f"Reading from {file_path}")

    df = spark.read.parquet(file_path)  

    row_count = df.count()
    logger.info(f"Rows read from silver: {row_count}")
    return df



def aggregate_by_hour(df):
    """Aggregate trips by pickup hour to find peak hours and hourly metrics."""
    logger.info("Aggregating metrics by pickup hour") 

    df_hourly = (
        df.withColumn("year", year(col("tpep_pickup_datetime")))
        .withColumn("month", month(col("tpep_pickup_datetime")))
        .withColumn("pickup_hour", hour(col("tpep_pickup_datetime")))
        .groupBy("year", "month", "pickup_hour")
        .agg(
            count("*").alias("trip_count"),
            sum("total_amount").alias("total_revenue"),
            avg("tip_amount").alias("avg_tip"),
            avg("fare_amount").alias("avg_fare"),
        )
        .orderBy("year", "month", "pickup_hour")
    )
    return df_hourly



def aggregate_by_zone(df):
    """Aggregate trips by pickup zone to find the busiest zones and their metrics."""
    logger.info("Aggregating metrics by pickup zone")

    df_zone = (
        df.withColumn("year", year(col("tpep_pickup_datetime")))
        .withColumn("month", month(col("tpep_pickup_datetime")))
        .groupBy("year", "month", "PULocationID")
        .agg(
            count("*").alias("trip_count"),
            sum("total_amount").alias("total_revenue"),
            avg("trip_distance").alias("avg_distance"),
        )
        .orderBy("year", "month", col("trip_count").desc())
    )
    return df_zone



def aggregate_by_day(df):
    """Aggregate trips by pickup date to see daily business evolution.""" 
    logger.info("Aggregating metrics by pickup date")

    df_daily = (
        df.withColumn("pickup_date", to_date(col("tpep_pickup_datetime")))
        .groupby("pickup_date")
        .agg (
            count("*").alias("trip_count"),
            sum("total_amount").alias("total_revenue"),
            avg("tip_amount").alias("avg_tip"),
            avg("fare_amount").alias("avg_fare"),
        )
        .orderBy("pickup_date")
    )
    return df_daily



def ensure_bucket_exists(bucket_name: str):
    """Create the bucket in MinIO if it doesn't exist yet.""" 
    client = get_minio_client()
    existing = [b["Name"] for b in client.list_buckets()["Buckets"]] 
    if bucket_name not in existing:
        client.create_bucket(Bucket=bucket_name)
        logger.info(f"Bucket '{bucket_name}' created.")



def write_gold(df, table_name: str, year: str, month: str):
    """Write an aggregated table to the gold layer in MinIO."""
    ensure_bucket_exists("gold")

    file_path = f"{GOLD_BUCKET}/{table_name}/yellow_tripdata_{year}-{month}.parquet" 
    logger.info(f"Writing {table_name} to {file_path}") 

    df.write.mode("overwrite").parquet(file_path)
    logger.info(f"Successfully wrote {table_name} for {year}-{month}") 



def transform_month(spark, year: str, month: str):
    """Run all gold aggregations for one month."""
    logger.info(f"=== Building gold for {year}-{month} ===")

    df = read_silver(spark, year, month)

    df_hourly = aggregate_by_hour(df)
    write_gold(df_hourly, "metrics_by_hour", year, month)

    df_zone = aggregate_by_zone(df)
    write_gold(df_zone, "metrics_by_zone", year, month) 

    df_daily = aggregate_by_day(df)
    write_gold(df_daily, "metrics_by_day", year, month)

    logger.info(f"=== Finished gold for {year}.{month} ===")



def main():
    parser = argparse.ArgumentParser(description="Build gold aggregations from silver data") 
    parser.add_argument("--year", required=True, help="Year, e.g. 2024")
    parser.add_argument("--months", required=True, nargs="+", help="Months, e.g. 01")
    args = parser.parse_args()

    spark = get_spark_session("transform_gold")

    for m in args.months:
        month = m.zfill(2)
        transform_month(spark, args.year, month)

    spark.stop()
    logger.info("Gold transformation finished.")

if __name__ == "__main__":
    main()



