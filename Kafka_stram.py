import pandas as pd
from confluent_kafka import Producer
import json
import sys
import time

def delivery_report(err, msg):
    if err is not None:
        print(f'Message delivery failed: {err}')
    else:
        print(f'Message {msg.partition()}:{msg.offset()} sent')

conf = {
    'bootstrap.servers': 'localhost:29092',
    'client.id': 'python-producer'
}

try:
    producer = Producer(conf)
    print("Producer connected to Kafka (localhost:29092)")
except Exception as e:
    print(f"Connection error: {e}")
    sys.exit(1)

try:
    csv_path = "/home/alireza/workspace/hadoop/video/green_tripdata_2025-01.csv"
    df = pd.read_csv(csv_path)
    print(f"CSV file read - {len(df)} rows")
    print(f"  Columns: {list(df.columns)[:5]}...")
except FileNotFoundError:
    print(f"File not found: {csv_path}")
    sys.exit(1)
except Exception as e:
    print(f"Error reading file: {e}")
    sys.exit(1)

topic = 'taxi_trips'
print(f"\nStarting message sending to topic: {topic}")
print("=" * 70)

try:
    for idx, row in df.iterrows():
        message = row.to_json()
        
        producer.produce(
            topic, 
            value=message.encode('utf-8'),
            callback=delivery_report
        )
        
        if (idx + 1) % 1 == 0:
            producer.flush()
            print(f"  Message {idx + 1} sent - waiting 5 seconds...")
            time.sleep(5)
    
    producer.flush()
    print(f"\n{'=' * 70}")
    print(f"All {len(df)} messages sent successfully!")
    print("=" * 70)
    
except Exception as e:
    print(f"Error sending messages: {e}")
    sys.exit(1)
finally:
    producer.flush()