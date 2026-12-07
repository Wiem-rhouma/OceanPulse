
import boto3
from botocore.config import Config
from dotenv import load_dotenv
import os

load_dotenv()

s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT_URL"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
    region_name=os.getenv("S3_REGION"),
    config=Config(signature_version="s3v4")
)

buckets = [
    "oceanpulse-bronze",
    "oceanpulse-silver",
    "oceanpulse-gold"
]

for bucket in buckets:
    try:
        s3.create_bucket(Bucket=bucket)
        print(f"Created: {bucket}")
    except Exception as e:
        print(f"Error creating {bucket}: {e}")

print("\nFinal bucket list:")
for bucket in s3.list_buckets()["Buckets"]:
    print("-", bucket["Name"])
