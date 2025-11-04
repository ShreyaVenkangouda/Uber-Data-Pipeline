import os
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
import pandas as pd
from minio import Minio
from io import BytesIO
from dotenv import load_dotenv

# ==============================================================
#  LOAD ENVIRONMENT VARIABLES
# ==============================================================
load_dotenv()

SNOWFLAKE_USER = os.getenv("SNOWFLAKE_USER")
SNOWFLAKE_PASSWORD = os.getenv("SNOWFLAKE_PASSWORD")
SNOWFLAKE_ACCOUNT = os.getenv("SNOWFLAKE_ACCOUNT")
SNOWFLAKE_DATABASE = os.getenv("SNOWFLAKE_DATABASE", "UBER_DB")
SNOWFLAKE_SCHEMA = os.getenv("SNOWFLAKE_SCHEMA", "PUBLIC")
SNOWFLAKE_WAREHOUSE = os.getenv("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH")
SNOWFLAKE_TABLE = os.getenv("SNOWFLAKE_TABLE", "UBER_TRIPS")

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "uber-bucket")

# ==============================================================
#  MINIO CLIENT SETUP
# ==============================================================
minio_client = Minio(
    MINIO_ENDPOINT.replace("http://", "").replace("https://", ""),
    access_key=MINIO_ACCESS_KEY,
    secret_key=MINIO_SECRET_KEY,
    secure=False
)

# ==============================================================
#  CONNECT TO SNOWFLAKE
# ==============================================================
print("🔗 Connecting to Snowflake...")
conn = snowflake.connector.connect(
    user=SNOWFLAKE_USER,
    password=SNOWFLAKE_PASSWORD,
    account=SNOWFLAKE_ACCOUNT,
    warehouse=SNOWFLAKE_WAREHOUSE,
    database=SNOWFLAKE_DATABASE,
    schema=SNOWFLAKE_SCHEMA,
)
cur = conn.cursor()
print("✅ Connected to Snowflake successfully.")

# ==============================================================
#  CREATE TABLE IF NOT EXISTS
# ==============================================================
cur.execute(f"""
CREATE TABLE IF NOT EXISTS {SNOWFLAKE_SCHEMA}.{SNOWFLAKE_TABLE} (
    PICKUP_DATETIME TIMESTAMP,
    DROPOFF_DATETIME TIMESTAMP,
    PASSENGER_COUNT INT,
    TRIP_DISTANCE FLOAT,
    FARE_AMOUNT FLOAT,
    PAYMENT_TYPE STRING,
    VEHICLE STRING
)
""")
print(f"✅ Table {SNOWFLAKE_SCHEMA}.{SNOWFLAKE_TABLE} check/creation complete.")

# ==============================================================
#  FIND LATEST PARQUET FILE IN MINIO
# ==============================================================
print("🔍 Checking MinIO for curated parquet files...")
objects = [
    obj for obj in minio_client.list_objects(MINIO_BUCKET, prefix="curated/", recursive=True)
    if obj.object_name.endswith(".parquet")
]

if not objects:
    raise Exception("❌ No .parquet files found in curated/ directory in MinIO!")

latest_file = max(objects, key=lambda x: x.last_modified)
print(f"📦 Latest file found in MinIO: {latest_file.object_name}")

# ==============================================================
#  LOAD PARQUET FILE INTO DATAFRAME
# ==============================================================
response = minio_client.get_object(MINIO_BUCKET, latest_file.object_name)
data = BytesIO(response.read())
response.close()
response.release_conn()

df = pd.read_parquet(data)
print(f"✅ DataFrame loaded successfully with {len(df)} rows and {len(df.columns)} columns.")

# ==============================================================
#  CLEAN AND MAP COLUMNS TO MATCH SNOWFLAKE TABLE
# ==============================================================
expected_cols = [
    "pickup_datetime",
    "dropoff_datetime",
    "passenger_count",
    "trip_distance",
    "fare_amount",
    "payment_type",
    "vehicle"
]

# Rename NYC taxi schema columns if needed
rename_map = {
    "tpep_pickup_datetime": "pickup_datetime",
    "tpep_dropoff_datetime": "dropoff_datetime"
}
df = df.rename(columns=rename_map)

# Keep only expected columns
df = df[[c for c in expected_cols if c in df.columns]]

# Add any missing columns as None
for col in expected_cols:
    if col not in df.columns:
        df[col] = None

# Convert all column names to uppercase (Snowflake standard)
df.columns = [col.upper() for col in df.columns]

print(f"🧹 Cleaned DataFrame with columns: {list(df.columns)}")

# ==============================================================
#  LOAD DATA INTO SNOWFLAKE
# ==============================================================
print("⬆️ Loading data into Snowflake...")
success, nchunks, nrows, _ = write_pandas(
    conn,
    df,
    table_name=SNOWFLAKE_TABLE,
    schema=SNOWFLAKE_SCHEMA,
    auto_create_table=False
)

if success:
    print(f"✅ {nrows} rows successfully loaded into {SNOWFLAKE_SCHEMA}.{SNOWFLAKE_TABLE} ({nchunks} chunks).")
else:
    print("❌ Failed to write data to Snowflake.")

# ==============================================================
#  CLEANUP
# ==============================================================
cur.close()
conn.close()
print("🔒 Connection closed. Load to Snowflake completed successfully.")
