# spark/transform_trips.py - reads data/uber_cleaned.csv and writes parquet to data/curated_trips
import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp, hour, dayofweek
from dotenv import load_dotenv

load_dotenv()
BASE = os.path.join(os.path.dirname(__file__), '..')
IN_CSV = os.path.join(BASE, 'data', 'uber_cleaned.csv')
OUT = os.path.join(BASE, 'data', 'curated_trips')

spark = SparkSession.builder.appName('uber_transform_local').getOrCreate()
df = spark.read.option('header',True).csv(IN_CSV)

if 'pickup_time' in df.columns:
    df = df.withColumn('pickup_time', to_timestamp(col('pickup_time')))
if 'drop_off_time' in df.columns:
    df = df.withColumn('drop_off_time', to_timestamp(col('drop_off_time')))

df = df.withColumn('trip_duration_min', (col('drop_off_time').cast('long') - col('pickup_time').cast('long'))/60)
df = df.withColumn('trip_hour', hour(col('pickup_time'))).withColumn('trip_dayofweek', dayofweek(col('pickup_time')))
df.write.mode('overwrite').parquet(OUT)
print('Wrote parquet to', OUT)
spark.stop()
