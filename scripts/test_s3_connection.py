
import boto3
from botocore.config import Config
from dotenv import load_dotenv
import os

# Load environment variables
load_dotenv()

# S3 configuration
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT_URL"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
    region_name=os.getenv("S3_REGION"),
    config=Config(signature_version="s3v4")
)

# Test connection
try:
    response = s3.list_buckets()

    print("Connection to SeaweedFS: SUCCESS")
    print("\nAvailable buckets:")

    for bucket in response["Buckets"]:
        print("-", bucket["Name"])

except Exception as e:
    print("Connection failed:")
    print(e)
