from pathlib import Path
import duckdb

PROJECT_DIR = Path(r"C:\Users\wiwir\OceanPulse")
P = (PROJECT_DIR / "exploration" / "parquet").as_posix()
TEMP = (PROJECT_DIR / "exploration" / "duckdb_temp").as_posix()

con = duckdb.connect(":memory:")
con.execute("SET memory_limit='2GB'")
con.execute("SET threads=1")
con.execute("SET preserve_insertion_order=false")
con.execute(f"SET temp_directory='{TEMP}'")
con.execute("SET max_temp_directory_size='50GiB'")

year = 2020
total = dups = 0
for m in range(1, 13):
    r = con.execute(f"""
        SELECT COUNT(*),
               COUNT(DISTINCT (date_clean, latitude, longitude, flag, geartype))
        FROM read_parquet('{P}/fishing_{year}.parquet')
        WHERE MONTH(date_clean) = {m}
    """).fetchone()
    total += r[0]
    dups += r[0] - r[1]
    print(f"{year}-{m:02d}: rows={r[0]:,}  duplicates={r[0] - r[1]:,}")
print(f"{year}: rows={total:,}  duplicates={dups:,}")

con.close()