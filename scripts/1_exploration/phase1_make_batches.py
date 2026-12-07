import os
from pathlib import Path
import boto3
from dotenv import load_dotenv

load_dotenv(Path(r"C:\Users\wiwir\OceanPulse") / ".env")
s3 = boto3.resource("s3", endpoint_url=os.environ["S3_ENDPOINT_URL"],
                    aws_access_key_id=os.environ["S3_ACCESS_KEY"],
                    aws_secret_access_key=os.environ["S3_SECRET_KEY"],
                    region_name=os.environ.get("S3_REGION", "us-east-1"))
objs = list(s3.Bucket(os.environ["S3_BUCKET"]).objects.filter(Prefix="fishing_bronze/"))
print(f"{len(objs)} objects found under fishing_bronze/")
# Uncomment the next line only if you want to delete them:
# s3.Bucket(os.environ["S3_BUCKET"]).objects.filter(Prefix="fishing_bronze/").delete()