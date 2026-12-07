
import os
import duckdb
from dotenv import load_dotenv
from urllib.parse import urlparse

load_dotenv()

endpoint_url = os.getenv("S3_ENDPOINT_URL")
access_key = os.getenv("S3_ACCESS_KEY")
secret_key = os.getenv("S3_SECRET_KEY")

if not all([endpoint_url, access_key, secret_key]):
    raise ValueError("Missing S3 configuration in .env")

# Extract host and port from the endpoint
endpoint = urlparse(endpoint_url).netloc or endpoint_url

# Safely quote SQL string values
def sql_string(value):
    return "'" + value.replace("'", "''") + "'"

con = duckdb.connect(":memory:")

print("1. Loading DuckDB extensions...")
con.execute("INSTALL httpfs")
con.execute("LOAD httpfs")
con.execute("INSTALL delta")
con.execute("LOAD delta")
print("   Extensions: SUCCESS")

print("2. Configuring SeaweedFS credentials...")

con.execute(f"""
    CREATE OR REPLACE SECRET oceanpulse_s3 (
        TYPE s3,
        KEY_ID {sql_string(access_key)},
        SECRET {sql_string(secret_key)},
        ENDPOINT {sql_string(endpoint)},
        URL_STYLE 'path',
        USE_SSL false
    )
""")

print("   S3 configuration: SUCCESS")

print("3. Querying Delta table from SeaweedFS...")

table_path = "s3://oceanpulse-bronze/integration_test/delta_table"

result = con.execute(f"""
    SELECT *
    FROM delta_scan('{table_path}')
    ORDER BY id
""").fetchdf()

print("\nQuery result:")
print(result)

print("\n4. Checking results...")

assert len(result) == 3
assert result["id"].tolist() == [1, 2, 3]

print("   Row count: SUCCESS")
print("   Data verification: SUCCESS")
print("\nDuckDB + Delta Lake + SeaweedFS: SUCCESS")

con.close()