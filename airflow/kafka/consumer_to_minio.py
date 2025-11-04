import os
import json
import time
import logging
from datetime import datetime
from kafka import KafkaConsumer
from dotenv import load_dotenv
import boto3

def consume_to_minio():
    # === Load environment variables ===
    load_dotenv()

    # === Kafka Config ===
    KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")
    TOPIC = os.getenv("KAFKA_TOPIC", "uber_trips")

    # === MinIO Config ===
    MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
    MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "minioadmin")
    MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "minioadmin")
    MINIO_BUCKET = os.getenv("MINIO_BUCKET", "uber-bucket")

    # === Consumer Configs ===
    BATCH_SIZE = int(os.getenv("BATCH_SIZE", "1000"))
    FLUSH_INTERVAL = int(os.getenv("FLUSH_INTERVAL", "30"))  # seconds
    MAX_RUNTIME = int(os.getenv("MAX_RUNTIME", "120"))  # seconds (2 min default)

    # === Setup Logging ===
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
    )
    log = logging.getLogger("KafkaConsumerToMinIO")

    log.info(f"🚀 Connecting to Kafka broker: {KAFKA_BROKER}, topic: {TOPIC}")

    # === Connect to Kafka ===
    consumer = KafkaConsumer(
        TOPIC,
        bootstrap_servers=[KAFKA_BROKER],
        value_deserializer=lambda m: json.loads(m.decode("utf-8")),
        auto_offset_reset="earliest",
        enable_auto_commit=True,
        group_id="uber-consumer-group",
        consumer_timeout_ms=10000  # exit if idle for 10s
    )

    # === Connect to MinIO ===
    log.info(f"🔗 Connecting to MinIO at: {MINIO_ENDPOINT}")
    s3 = boto3.client(
        "s3",
        endpoint_url=MINIO_ENDPOINT,
        aws_access_key_id=MINIO_ACCESS_KEY,
        aws_secret_access_key=MINIO_SECRET_KEY,
    )

    # === Ensure bucket exists ===
    try:
        s3.head_bucket(Bucket=MINIO_BUCKET)
        log.info(f"✅ Bucket '{MINIO_BUCKET}' already exists.")
    except Exception:
        s3.create_bucket(Bucket=MINIO_BUCKET)
        log.info(f"🪣 Created new bucket: {MINIO_BUCKET}")

    # === Start consuming messages ===
    log.info(f"📡 Listening for messages on topic '{TOPIC}' ...")
    buffer = []
    last_flush_time = time.time()
    start_time = time.time()
    message_count = 0

    try:
        for msg in consumer:
            buffer.append(msg.value)
            message_count += 1

            # Periodically flush messages
            if len(buffer) >= BATCH_SIZE or (time.time() - last_flush_time) > FLUSH_INTERVAL:
                key = f"raw/uber_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}.json"
                s3.put_object(
                    Bucket=MINIO_BUCKET,
                    Key=key,
                    Body=json.dumps(buffer, indent=2).encode("utf-8"),
                )
                log.info(f"✅ Uploaded {len(buffer)} messages to MinIO as {key}")
                buffer.clear()
                last_flush_time = time.time()

            if message_count % 5000 == 0:
                log.info(f"📦 Processed {message_count:,} messages so far...")

            # Stop after MAX_RUNTIME seconds
            if (time.time() - start_time) > MAX_RUNTIME:
                log.info(f"⏰ Max runtime {MAX_RUNTIME}s reached. Exiting consumer.")
                break

        # Flush remaining messages
        if buffer:
            key = f"raw/uber_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_final.json"
            s3.put_object(
                Bucket=MINIO_BUCKET,
                Key=key,
                Body=json.dumps(buffer, indent=2).encode("utf-8"),
            )
            log.info(f"✅ Uploaded remaining {len(buffer)} messages to MinIO as {key}")

    except KeyboardInterrupt:
        log.warning("⏹️ Consumer interrupted manually.")
        if buffer:
            key = f"raw/uber_{datetime.utcnow().strftime('%Y%m%d_%H%M%S')}_manual.json"
            s3.put_object(
                Bucket=MINIO_BUCKET,
                Key=key,
                Body=json.dumps(buffer, indent=2).encode("utf-8"),
            )
            log.info(f"✅ Uploaded remaining {len(buffer)} messages to MinIO as {key}")
    except Exception as e:
        log.error(f"❌ Error in consumer: {e}")
    finally:
        consumer.close()
        log.info(f"🏁 Finished consuming {message_count:,} messages. Consumer closed cleanly.")

if __name__ == "__main__":
    consume_to_minio()
