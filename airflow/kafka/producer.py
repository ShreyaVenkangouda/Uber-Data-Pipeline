import os
import json
import time
import pandas as pd
from kafka import KafkaProducer
from dotenv import load_dotenv

# Load environment variables
load_dotenv()

# Environment variables (with Docker-safe defaults)
KAFKA_BROKER = os.getenv('KAFKA_BROKER', 'kafka:9092')
TOPIC = os.getenv('KAFKA_TOPIC', 'uber_trips')
CSV = '/opt/airflow/data/uber_cleaned.csv'

# Optional configuration
BATCH_SIZE = int(os.getenv('PRODUCER_BATCH_SIZE', '1000'))
SLEEP_INTERVAL = float(os.getenv('PRODUCER_SLEEP', '0.001'))

def produce_messages():
    print(f"🚀 Connecting to Kafka broker: {KAFKA_BROKER}, topic: {TOPIC}")
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v, default=str).encode('utf-8')
    )

    if not os.path.exists(CSV):
        print(f"❌ CSV file not found at: {CSV}")
        return

    df = pd.read_csv(CSV)
    total_rows = len(df)
    print(f"✅ Loaded {total_rows:,} rows from CSV")

    sent_count = 0
    start_time = time.time()

    for i, row in df.iterrows():
        message = row.dropna().to_dict()
        try:
            producer.send(TOPIC, value=message)
        except Exception as e:
            print(f"❌ Error sending message: {e}")
        sent_count += 1

        if sent_count % BATCH_SIZE == 0:
            producer.flush()
            print(f"📦 Sent {sent_count:,}/{total_rows:,} messages to Kafka...")
            time.sleep(SLEEP_INTERVAL)

    producer.flush()
    producer.close()
    duration = time.time() - start_time

    print(f"\n✅ Done sending {sent_count:,} messages to Kafka topic '{TOPIC}'")
    print(f"⏱️ Total time: {duration:.2f} seconds")
    print("💡 Producer job completed successfully.")

if __name__ == "__main__":
    produce_messages()
