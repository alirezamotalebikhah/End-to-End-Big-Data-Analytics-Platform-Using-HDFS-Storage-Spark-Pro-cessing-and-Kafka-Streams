from confluent_kafka import Consumer, KafkaError
import json
import sys

# ==========================
# تنظیمات Kafka Consumer
# ==========================
kafka_conf = {
    'bootstrap.servers': 'localhost:29092',
    'group.id': 'simple_reader',
    'auto.offset.reset': 'latest',  # آخرین پیام‌ها
    'enable.auto.commit': False,
}

try:
    consumer = Consumer(kafka_conf)
    print("✓ Kafka Consumer متصل شد")
    consumer.subscribe(['taxi_trips'])
    print("✓ Subscribe شد به topic: taxi_trips\n")
except Exception as e:
    print(f"❌ خطا: {e}")
    sys.exit(1)

# ==========================
# خواندن 5 پیام آخر
# ==========================
print("=" * 100)
print("خواندن 5 پیام آخر از Kafka...")
print("=" * 100 + "\n")

messages = []
count = 0

try:
    while count < 5:
        msg = consumer.poll(timeout=1.0)
        
        if msg is None:
            print("⏳ منتظر پیام‌ها...")
            continue
        
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            else:
                print(f"خطا: {msg.error()}")
            continue
        
        try:
            message_json = msg.value().decode('utf-8')
            message_data = json.loads(message_json)
            messages.append(message_data)
            count += 1
            print(f"پیام {count}:")
            print(json.dumps(message_data, indent=2))
            print()
            
        except:
            continue
    
    print("✓ تمام!")
    
except KeyboardInterrupt:
    print("\nمتوقف شد")
finally:
    consumer.close()