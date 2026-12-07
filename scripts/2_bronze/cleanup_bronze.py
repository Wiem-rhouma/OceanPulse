import os
from pathlib import Path

import boto3
from dotenv import load_dotenv

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
load_dotenv(PROJECT_DIR / ".env")

BUCKET = os.environ["S3_BUCKET"]
PREFIX = "fishing_bronze/"

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["S3_ENDPOINT_URL"],
    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
    region_name=os.environ.get("S3_REGION", "us-east-1"),
)

try:
    s3.head_bucket(Bucket=BUCKET)
except Exception as e:
    raise SystemExit(f"Bucket '{BUCKET}' not reachable: {e}")

keys, size = [], 0
for page in s3.get_paginator("list_objects_v2").paginate(Bucket=BUCKET, Prefix=PREFIX):
    for o in page.get("Contents", []):
        keys.append(o["Key"])
        size += o["Size"]

print(f"Bucket: {BUCKET}")
print(f"Objects under '{PREFIX}': {len(keys)} ({size / 1024**2:.1f} MB)")
for k in keys[:10]:
    print("  ", k)

if not keys:
    print("Nothing to delete. The bucket is clean.")
else:
    if input("\nDelete all of these? Type 'yes': ").strip().lower() == "yes":
        for i in range(0, len(keys), 1000):
            s3.delete_objects(
                Bucket=BUCKET,
                Delete={"Objects": [{"Key": k} for k in keys[i:i + 1000]]},
            )
        print(f"{len(keys)} objects deleted.")
    else:
        print("Cancelled.")