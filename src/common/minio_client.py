import os
import boto3
from dotenv import load_dotenv

load_dotenv() # Load variables from the .env file

def get_minio_client():
    """ Create and return a boto3 client connecteed to MinIO. """
    client = boto3.client(
        "s3",
        endpoint_url = "http://localhost:9000",
        aws_access_key_id = os.getenv("MINIO_ROOT_USER"),
        aws_secret_access_key = os.getenv("MINIO_ROOT_PASSWORD"),

    )
    return client
