"""
ETL Step 3: Transform raw JSON files from MinIO (s3a://<bucket>/raw/*.json)
and write cleaned Parquet back to MinIO (s3a://<bucket>/curated/).

Run with:
    spark-submit \
        --master local[*] \
        --jars /opt/airflow/spark/jars/hadoop-aws-3.3.4.jar,/opt/airflow/spark/jars/aws-java-sdk-bundle-1.12.262.jar \
        spark/transform_trips.py
"""

import os
from datetime import datetime
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, when, to_timestamp

# Load environment variables
load_dotenv()

# ✅ Use Docker service name 'minio' (not localhost)
MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_BUCKET = os.getenv("MINIO_BUCKET", "uber-bucket")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")


def transform_trips():
    """Main ETL: Read raw JSON → Clean → Write Parquet"""
    print("🚀 Starting Spark transformation job...")

    # ✅ Spark–MinIO configuration
    spark = (
        SparkSession.builder
        .appName("UberTransform")
        .master("local[*]")
        .config("spark.hadoop.fs.s3a.endpoint", MINIO_ENDPOINT)
        .config("spark.hadoop.fs.s3a.access.key", MINIO_ACCESS_KEY)
        .config("spark.hadoop.fs.s3a.secret.key", MINIO_SECRET_KEY)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    # ====== Read raw JSON from MinIO ======
    s3_path = f"s3a://{MINIO_BUCKET}/raw/*.json"
    print(f"\n📥 Reading raw data from: {s3_path}")

    try:
        # ✅ Enable multiline JSON parsing (array format)
        df = spark.read.option("multiline", "true").json(s3_path)
        print(f"✅ Records read: {df.count()}")
        df.printSchema()
    except Exception as e:
        print(f"❌ Error reading from MinIO: {e}")
        spark.stop()
        raise

    # ====== Clean and transform ======
    print("\n🧹 Cleaning and transforming data...")
    df_clean = (
        df.withColumn("fare_amount", col("fare_amount").cast("double"))
          .withColumn("trip_distance", col("trip_distance").cast("double"))
          .withColumn("passenger_count", col("passenger_count").cast("int"))
          .withColumn("pickup_datetime", to_timestamp(col("Pickup Time"), "M/d/yyyy H:mm"))
          .withColumn("dropoff_datetime", to_timestamp(col("Drop Off Time"), "M/d/yyyy H:mm"))
          .withColumn("payment_type", when(col("Payment_type").isNull(), "UNKNOWN")
                      .otherwise(col("Payment_type")))
    )

    print("✅ Data cleaning complete.")
    df_clean.printSchema()

    # ====== Write cleaned Parquet back to MinIO ======
    timestamped_dir = datetime.utcnow().strftime("%Y%m%d_%H%M%S")
    out_path = f"s3a://{MINIO_BUCKET}/curated/{timestamped_dir}"
    print(f"\n💾 Writing cleaned Parquet to: {out_path}")

    df_clean.write.mode("overwrite").parquet(out_path)

    spark.stop()
    print(f"\n✅ Spark transformation complete! Output written to: {out_path}")
    return out_path


if __name__ == "__main__":
    transform_trips()
