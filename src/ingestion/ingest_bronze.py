import sys
import argparse
import requests
from pathlib import Path

# --- Allow importing modules from the src/ folder ---
sys.path.append(str(Path(__file__).resolve().parent.parent))

from common.minio_client import get_minio_client

# --- Constants ---
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
DATA_DIR = Path("data")
BUCKET_NAME = "bronze"


def download_month(year: str, month: str) -> Path:
    """ Download one month of yellow taxi data to the local data/ folder. """
    file_name = f"yellow_tripdata_{year}-{month}.parquet"
    file_url = f"{BASE_URL}/{file_name}"
    destination = DATA_DIR / file_name

    # --- Skip download if the already exists locally ---
    if destination.exists():
        print(f"{file_name} already exists, skipping download")
        return destination

    print(f"Downloading {file_url}...")
    response = requests.get(file_url, timeout=30)
    response.raise_for_status()  # Stop if the download failed

    DATA_DIR.mkdir(exist_ok=True)  # Create the data directory if it doesn't exist 
    destination.write_bytes(response.content)  # Save the file
    print(f"Saved to {destination}")
    return destination 



def upload_month(year: str, month:str) -> None:
    """ Upload one month of yellow taxi data from the local data/ folder to MinIO. """
    file_name = f"yellow_tripdata_{year}-{month}.parquet"
    local_path = DATA_DIR / file_name

    # --- Connect to MinIO ---
    client = get_minio_client()

    # --- Create the bucket if it doesn't exist ---
    existing_buckets = [b["Name"] for b in client.list_buckets()["Buckets"]]
    if BUCKET_NAME not in existing_buckets:
        client.create_bucket(Bucket=BUCKET_NAME)
        print(f"Bucket '{BUCKET_NAME}' created.")
    else:
        print(f"Bucket '{BUCKET_NAME}' already exists.")

    # --- Upload the file ---
    print(f"Uploading {local_path} to bucket '{BUCKET_NAME}'...")
    client.upload_file(str(local_path), BUCKET_NAME, file_name)
    print(f"File uploaded successfully")



def ingest_month(year: str, month: str) -> None:
    """Full ingestion for one month: download + upload to bronze."""
    download_month(year, month)
    upload_month(year, month)



def main():
    parser = argparse.ArgumentParser(description="Ingest NYC TLC yellow taxi data into bronze")
    parser.add_argument("--year", required=True, help="Year, e.g. 2024")
    parser.add_argument("--months", required=True, nargs="+", help="Months, e.g. 1 2 3")
    args = parser.parse_args()

    for m in args.months:
        month = m.zfill(2) # Turn '1' into '01'
        print(f"\n=== Ingesting {args.year}-{month}===")
        ingest_month(args.year, month)

    print("\nIngestion finished.")

if __name__ == "__main__":
    main()






