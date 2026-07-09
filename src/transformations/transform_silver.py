import sys
import logging
import argparse
from pathlib import Path

from pyspark.sql.functions import unix_timestamp, when, col, year, month 
from pyspark.sql.types import IntegerType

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
BRONZE_BUCKET = "s3a://bronze"
SILVER_BUCKET = "s3a://silver"


def read_bronze(spark, year: str, month: str):
    """Read one month of raw data from the bronze layer in MinIO."""
    file_path = f"{BRONZE_BUCKET}/yellow_tripdata_{year}-{month}.parquet"
    logger.info(f"Reading from {file_path}")

    df = spark.read.parquet(file_path)

    row_count = df.count()
    logger.info(f"Rows read from bronze: {row_count}")
    return df



def add_trip_duration(df):
    """Add a trip_duration_min column (dropoff - pickup, in minutes)."""
    logger.info("Adding trip_duration_min column")

    df = df.withColumn(
        "trip_duration_min",
        (unix_timestamp("tpep_dropoff_datetime") - unix_timestamp("tpep_pickup_datetime")) /60 
    )

    return df


def fix_ratecode(df):
    """Replace invalid RatecodeID = 99 with null (it means 'unknown')."""
    logger.info("Replacing RatecodeID = 99 with null")

    df = df.withColumn(
        "RatecodeID",
        when(col("RatecodeID") == 99, None).otherwise(col("RatecodeID"))
    )

    return df


def filter_invalid_rows(df):
    """Filter out rows with invalid values, based on the silver desing rules."""
    rows_before = df.count()
    logger.info(f"Rows before filtering: {rows_before}")

    df = df.filter(
        (col("trip_distance") > 0) & (col("trip_distance") <= 100) &
        (col("fare_amount") > 0) & (col("fare_amount") <= 500) &
        (col("trip_duration_min") > 0) & (col("trip_duration_min") <= 180) &
        (col("passenger_count") <= 6)
    ) 

    rows_after = df.count()
    logger.info(f"Rows after filtering: {rows_after}")
    logger.info(f"Rows removed: {rows_before - rows_after}")

    return df


def filter_valid_dates(df, target_year: str, target_month: str):
    """Keep only trips whose pickup date falls in the expected year and months."""
    rows_before = df.count()
    logger.info(f"Rows before date filtering: {rows_before}")

    df = df.filter(
        (year(col("tpep_pickup_datetime")) == int(target_year)) &
        (month(col("tpep_pickup_datetime")) == int(target_month))
    )

    rows_after = df.count()
    logger.info(f"Rows after date filtering: {rows_after}")
    logger.info(f"Rows removed by date filter: {rows_before - rows_after}")

    return df



def fill_passenger_nulls(df):
    """Fill null passenger_count with 1 (the most common value)."""
    logger.info("Filling null passenger_count with 1")

    df = df.fillna({"passenger_count": 1})

    return df 


def standardize_types(df):
    """Cast code/count columns from long to integer (smaller, consistent type)."""
    logger.info("Standardizing column types (long -> integer)")

    columns_to_cast = ["passenger_count", "payment_type", "RatecodeID"]
    for column in columns_to_cast:
        df = df.withColumn(column, col(column). cast(IntegerType()))

    return df

def ensure_bucket_exists(bucket_name: str):
    """Create the bucket in MinIO if it doesn't exist yet."""
    client = get_minio_client() 
    existing = [b["Name"] for b in client.list_buckets()["Buckets"]]
    if bucket_name not in existing:
        client.create_bucket(Bucket=bucket_name)
        logger.info(f"Bucket '{bucket_name}' created.")



def write_silver(df, year: str, month: str):
    """Write the cleaned DataFrame to the silver layer in MinIO."""
    ensure_bucket_exists("silver")

    file_path = f"{SILVER_BUCKET}/yellow_tripdata_{year}-{month}.parquet"
    logger.info(f"Writing to {file_path}")

    df.write.mode("overwrite").parquet(file_path)
    logger.info(f"Successfully wrote silver data for {year}-{month}")



def transform_month (spark, year: str, month: str):
    """Run the full silver transformationn for one month."""
    logger.info(f"=== Transforming {year}-{month} ===")

    df = read_bronze(spark, year, month)
    df = add_trip_duration(df)
    df = fix_ratecode(df)
    df = filter_invalid_rows(df)
    df = filter_valid_dates(df, year, month)
    df = fill_passenger_nulls(df)
    df = standardize_types(df)
    write_silver(df, year, month)

    logger.info(f"=== Finished {year}-{month} ===")



def main():
    parser = argparse.ArgumentParser(description="Transform NYC TLC data from bronze to silver") 
    parser.add_argument("--year", required=True, help="Year, e.g. 2024")
    parser.add_argument("--months", required=True, nargs="+", help="Months, e.g. 1 2 3")
    args = parser.parse_args()

    spark = get_spark_session("Transform_silver") 

    for m in args.months:
        month = m.zfill(2) # Turn '1' into '01'
        transform_month(spark, args.year, month)
    
    spark.stop() 
    logger.info("Silver transformation finished.") 

if __name__ == "__main__":
    main()



