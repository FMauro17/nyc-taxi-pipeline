import sys
import logging
import argparse
from pathlib import Path

from sqlalchemy import create_engine, text

# Allow importing modules from the src/folder
sys.path.append(str(Path(__file__).resolve().parent.parent))

from common.spark_session import get_spark_session

# ---Load environment variables ---
from dotenv import load_dotenv
import os

env_path = Path(__file__).resolve().parent.parent.parent / ".env"
load_dotenv(dotenv_path=env_path) 

# --- Logging configuration ---
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)

# --- Constants ---
GOLD_BUCKET = "s3a://gold"



def get_mysql_engine():
    """Create a SQLAlchemy engine connected to the MySQL database."""
    user = os.getenv("MYSQL_ROOT_USER", "root")
    password = os.getenv("MYSQL_ROOT_PASSWORD")
    host = "localhost"
    port = 3306
    database = os.getenv("MYSQL_DATABASE", "nyc_taxi")

    connection_url = f"mysql+pymysql://{user}:{password}@{host}:{port}/{database}"
    engine = create_engine(connection_url)
    logger.info(f"MySQL engine created for database '{database}'")
    return engine




def delete_month_data(engine, mysql_table: str, year: str, month: str):
    """Delete existing rows for the given year/month, so the load is repeatable."""
    if mysql_table == "metrics_by_day":
        query = text(f"DELETE FROM {mysql_table} WHERE YEAR (pickup_date) = :year AND MONTH (pickup_date) = :month")
    else:
        query = text(f"DELETE FROM {mysql_table} WHERE year = :year AND month = :month")
    
    with engine.begin() as conn:
        result = conn.execute(query, {"year": int(year), "month": int(month)})
        logger.info(f"Deleted {result.rowcount} existing rows from '{mysql_table}' for {year}-{month}")




def load_table(spark, engine, gold_table: str, mysql_table: str, year: str, month: str):
    """Read one gold table from MinIO and load it into its MySQL table."""
    file_path = f"{GOLD_BUCKET}/{gold_table}/yellow_tripdata_{year}-{month}.parquet"
    logger.info(f"Reading {gold_table} from {file_path}")

    df_spark = spark.read.parquet(file_path)
    row_count = df_spark.count()
    logger.info(f"Rows read from gold: {row_count}")

    df_pandas = df_spark.toPandas()
    logger.info(f"Converted to pandas DataFrame")

    delete_month_data(engine, mysql_table, year, month)
    df_pandas.to_sql(mysql_table, con=engine, if_exists="append", index=False)
    logger.info(f"Loaded {len(df_pandas)} rows into MySQL table '{mysql_table}'")




def main():
    parser = argparse.ArgumentParser(description="Load gold metrics from MinIO into MySQL")
    parser.add_argument("--year", required=True, help="Year, e.g. 2024")
    parser.add_argument("--months", required=True, nargs="+", help="Months, e.g. 1 2 3")
    args = parser.parse_args() 

    spark = get_spark_session("load_metrics")
    engine = get_mysql_engine()

    tables = ["metrics_by_hour", "metrics_by_zone", "metrics_by_day"]

    for m in args.months:
        month = m.zfill(2)
        logger.info(f"=== Loading metrics for {args.year}-{month} ===")

        for table in tables:
            load_table(spark, engine, table, table, args.year, month)
        
        logger.info(f"=== Finished {args.year}-{month}")
    
    spark.stop()
    logger.info("Metrics load finished.")

if __name__ == "__main__":
    main()

