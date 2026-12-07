
import os
import pyarrow as pa
from dotenv import load_dotenv
from deltalake import write_deltalake, DeltaTable

load_dotenv()

# Read S3 configuration
endpoint = os.getenv("S3_ENDPOINT_URL")
access_key = os.getenv("S3_ACCESS_KEY")
secret_key = os.getenv("S3_SECRET_KEY")
region = os.getenv("S3_REGION")

if not all([endpoint, access_key, secret_key, region]):
    raise ValueError("Missing S3 configuration in .env")

# Delta Lake S3 configuration
storage_options = {
    "AWS_ENDPOINT_URL": endpoint,
    "AWS_ACCESS_KEY_ID": access_key,
    "AWS_SECRET_ACCESS_KEY": secret_key,
    "AWS_REGION": region,
    "AWS_VIRTUAL_HOSTED_STYLE_REQUEST": "false",
    "allow_http": "true",
    "AWS_S3_ALLOW_UNSAFE_RENAME": "true",
}

# Small sample dataset
data = pa.table({
    "id": [1, 2, 3],
    "zone": ["North", "Center", "South"],
    "fishing_hours": [12.5, 8.0, 15.2],
})

table_path = "s3://oceanpulse-bronze/integration_test/delta_table"

print("1. Writing Delta table to SeaweedFS...")

write_deltalake(
    table_path,
    data,
    mode="overwrite",
    storage_options=storage_options,
)

print("   Write: SUCCESS")

print("2. Reading Delta table...")

table = DeltaTable(
    table_path,
    storage_options=storage_options,
)

result = table.to_pyarrow_table()

print("   Read: SUCCESS")
print("   Delta version:", table.version())
print("   Number of rows:", result.num_rows)
print(result.to_pandas())

print("\nDelta Lake + SeaweedFS: SUCCESS")