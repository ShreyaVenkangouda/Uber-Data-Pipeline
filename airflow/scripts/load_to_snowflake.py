# snowflake/load_to_snowflake.py - reads parquet in data/curated_trips and writes to Snowflake RAW table
import os, glob
import pandas as pd
from dotenv import load_dotenv
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas

load_dotenv()
SF_USER = os.getenv('SNOWFLAKE_USER')
SF_PWD = os.getenv('SNOWFLAKE_PASSWORD')
SF_ACCOUNT = os.getenv('SNOWFLAKE_ACCOUNT')
SF_WH = os.getenv('SNOWFLAKE_WAREHOUSE','COMPUTE_WH')
SF_DB = os.getenv('SNOWFLAKE_DATABASE','UBER_DB')
SF_SCHEMA = os.getenv('SNOWFLAKE_SCHEMA','RAW')

parquets = glob.glob(os.path.join(os.path.dirname(__file__),'..','data','curated_trips','**','*.parquet'), recursive=True) + glob.glob(os.path.join(os.path.dirname(__file__),'..','data','curated_trips','*.parquet'))

if not parquets:
    raise SystemExit('No parquet files found. Run spark/transform_trips.py first.')

frames = []
for p in parquets:
    try:
        frames.append(pd.read_parquet(p))
    except Exception as e:
        print('Error reading', p, e)

df = pd.concat(frames, ignore_index=True)
df.columns = [c.upper() for c in df.columns]

ctx = snowflake.connector.connect(user=SF_USER, password=SF_PWD, account=SF_ACCOUNT, warehouse=SF_WH, database=SF_DB, schema=SF_SCHEMA, autocommit=True)
cs = ctx.cursor()
cs.execute(f'CREATE DATABASE IF NOT EXISTS {SF_DB}')
cs.execute(f'USE DATABASE {SF_DB}')
cs.execute(f'CREATE SCHEMA IF NOT EXISTS {SF_SCHEMA}')
cs.execute(f'USE SCHEMA {SF_SCHEMA}')
cs.execute("""CREATE TABLE IF NOT EXISTS RAW_UBER_TRIPS (TRIP_ID NUMBER,PICKUP_TIME TIMESTAMP_NTZ,DROP_OFF_TIME TIMESTAMP_NTZ,PASSENGER_COUNT NUMBER,TRIP_DISTANCE FLOAT,PULOCATIONID NUMBER,DOLOCATIONID NUMBER,FARE_AMOUNT FLOAT,SURGE_FEE FLOAT,VEHICLE STRING,PAYMENT_TYPE STRING,INGESTION_TS TIMESTAMP_NTZ DEFAULT CURRENT_TIMESTAMP());""")
cs.close()

success, nchunks, nrows, _ = write_pandas(ctx, df, 'RAW_UBER_TRIPS')
print('Wrote rows to Snowflake RAW_UBER_TRIPS:', nrows)
ctx.close()
