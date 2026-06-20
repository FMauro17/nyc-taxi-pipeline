import sys
from pathlib import Path

# Allow importing modules from the src/ folder
sys.path.append(str(Path(__file__).resolve().parent.parent))

from common.minio_client import get_minio_client

# --- Parameters ---
YEAR = "2024"
MONTH = "01"
BUCKET_NAME = "bronze"

# --- Paths ---
FILE_NAME = f"yellow_tripdata_{YEAR}-{MONTH}.parquet"
LOCAL_PATH = Path("data") / FILE_NAME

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
print(f"Uploading {LOCAL_PATH} to bucket '{BUCKET_NAME}'...")
client.upload_file(str(LOCAL_PATH), BUCKET_NAME, FILE_NAME)
print(f"File uploaded successfully")

