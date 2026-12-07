
import boto3
import os
from pathlib import Path
from dotenv import load_dotenv
from botocore.config import Config

load_dotenv()

# Connect to SeaweedFS
s3 = boto3.client(
    "s3",
    endpoint_url=os.getenv("S3_ENDPOINT_URL"),
    aws_access_key_id=os.getenv("S3_ACCESS_KEY"),
    aws_secret_access_key=os.getenv("S3_SECRET_KEY"),
    region_name=os.getenv("S3_REGION"),
    config=Config(signature_version="s3v4")
)

bucket = "oceanpulse-bronze"
local_file = Path("data/s3_test.txt")
download_file = Path("data/s3_test_downloaded.txt")

try:
    # 1. Upload
    s3.upload_file(str(local_file), bucket, "tests/s3_test.txt")
    print("1. Upload: SUCCESS")

    # 2. Verify object exists
    response = s3.head_object(
        Bucket=bucket,
        Key="tests/s3_test.txt"
    )
    print("2. Object verification: SUCCESS")
    print("   Size:", response["ContentLength"], "bytes")

    # 3. Download
    s3.download_file(
        bucket,
        "tests/s3_test.txt",
        str(download_file)
    )
    print("3. Download: SUCCESS")

    # 4. Compare contents
    original = local_file.read_bytes()
    downloaded = download_file.read_bytes()

    if original == downloaded:
        print("4. Content comparison: SUCCESS")
    else:
        print("4. Content comparison: FAILED")

except Exception as e:
    print("Storage test failed:", e)
