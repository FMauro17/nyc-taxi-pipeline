import requests
from pathlib import Path

# --- Parameters --- 
YEAR = "2024"
MONTH = "01"

# --- Construction of the URL and paths ---
BASE_URL = "https://d37ci6vzurychx.cloudfront.net/trip-data"
FILE_NAME = f"yellow_tripdata_{YEAR}-{MONTH}.parquet"
FILE_URL = f"{BASE_URL}/{FILE_NAME}"

DATA_DIR = Path("data")
DESTINATION = DATA_DIR / FILE_NAME

# --- Download ---
print(f"Downloading {FILE_URL}...")

response = requests.get(FILE_URL)
response.raise_for_status()  # Check if the request was successful

DATA_DIR.mkdir(exist_ok=True)  # Create the data directory if it doesn't exist 
DESTINATION.write_bytes(response.content)  # Save the file

print(f"File saved to {DESTINATION}")