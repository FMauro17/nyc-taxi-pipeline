import sys
import logging
from pathlib import Path

import pandas as pd
from sqlalchemy import create_engine

# Allow importing modules from the src/folder
sys.path.append(str(Path(__file__).resolve().parent.parent))

# --- Load enviroment variables ---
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


# --- Constant: path to the CSV seed file ---
CSV_PATH = Path(__file__).resolve().parent.parent.parent / "sql" / "seeds" / "taxi_zone_lookup.csv"



def load_zones():
    """Read the taxi zone lookup CSV and load it into the MySQL 'zones' table."""
    logger.info(f"Reading zones CSV from {CSV_PATH}")
    df = pd.read_csv(CSV_PATH)
    logger.info(f"Rows read from CSV: {len(df)}")

    df = df.rename(columns={
        "LocationID": "LocationID",
        "Borough": "borough",
        "Zone": "zone",
        "service_zone": "service_zone",
    })

    engine = get_mysql_engine()

    df.to_sql("zones", con=engine, if_exists="append", index=False)
    logger.info(f"Loaded {len(df)} rows into 'zones' table")


if __name__ == "__main__":
    load_zones()



