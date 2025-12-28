from confluent_kafka import Consumer, KafkaError
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType

# ساخت Spark Session
spark = SparkSession.builder \
    .appName("Kafka-Spark-Integration") \
    .getOrCreate()

# ==========================
# تنظیمات Kafka Consumer
# ==========================
kafka_conf = {
    'bootstrap.servers': 'localhost:29092',
    'group.id': 'simple_reader',
    'auto.offset.reset': 'latest',  # آخرین پیام‌ها
    'enable.auto.commit': False,
}

# تعریف نوع داده‌ها برای هر ستون
schema = StructType([
    StructField("VendorID", IntegerType(), True),
    StructField("lpep_pickup_datetime", StringType(), True),
    StructField("lpep_dropoff_datetime", StringType(), True),
    StructField("store_and_fwd_flag", StringType(), True),
    StructField("RatecodeID", FloatType(), True),
    StructField("PULocationID", IntegerType(), True),
    StructField("DOLocationID", IntegerType(), True),
    StructField("passenger_count", FloatType(), True),
    StructField("trip_distance", FloatType(), True),
    StructField("fare_amount", FloatType(), True),
    StructField("extra", FloatType(), True),
    StructField("mta_tax", FloatType(), True),
    StructField("tip_amount", FloatType(), True),
    StructField("tolls_amount", FloatType(), True),
    StructField("ehail_fee", FloatType(), True),
    StructField("improvement_surcharge", FloatType(), True),
    StructField("total_amount", FloatType(), True),
    StructField("payment_type", FloatType(), True),
    StructField("trip_type", FloatType(), True),
    StructField("congestion_surcharge", FloatType(), True),
    StructField("cbd_congestion_fee", FloatType(), True)
])

# Global variable to store DataFrame
df = spark.createDataFrame([], schema)  # شروع با یک DataFrame خالی

# خواندن داده‌ها از Kafka
def read_from_kafka(consumer):
    global df  # استفاده از df گلوبال
    consumer.subscribe(['taxi_trips'])  # تاپیک مورد نظر را به اینجا اضافه کنید

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"خطا: {msg.error()}")
                continue

            try:
                # دریافت داده JSON از Kafka
                message_json = msg.value().decode('utf-8')
                message_data = json.loads(message_json)  # تبدیل JSON به دیکشنری

                # بررسی ساختار داده‌ها
                print("ساختار داده‌ها:")
                print(f"کلیدها: {list(message_data.keys())}")

                # اضافه کردن داده‌ها به DataFrame
                df = process_with_spark(message_data, df)

            except json.JSONDecodeError as e:
                print(f"❌ خطا در تبدیل پیام به JSON: {e}")
                continue
            except Exception as e:
                print(f"❌ خطا در پردازش پیام: {e}")
                continue

    except KeyboardInterrupt:
        print("\nمتوقف شد")
    finally:
        consumer.close()

# تبدیل داده‌ها به Spark DataFrame
def process_with_spark(message_data, df):
    # تبدیل داده‌های JSON به DataFrame با استفاده از Schema
    new_df = spark.createDataFrame([message_data], schema=schema)

    # نمایش نام ستون‌ها (که از کلیدهای JSON ساخته شده)
    print("نام ستون‌های DataFrame:")
    print(new_df.columns)

    # بررسی اینکه آیا ستون‌های datetime وجود دارند یا نه
    if 'lpep_pickup_datetime' in new_df.columns and 'lpep_dropoff_datetime' in new_df.columns:
        # تبدیل ستون‌های datetime به timestamp
        new_df = new_df.withColumn('lpep_pickup_datetime', to_timestamp(col('lpep_pickup_datetime')))
        new_df = new_df.withColumn('lpep_dropoff_datetime', to_timestamp(col('lpep_dropoff_datetime')))
        print("ستون‌ها به Timestamp تبدیل شدند.")
    else:
        print("ستون‌های datetime در DataFrame موجود نیستند.")

    # ترکیب DataFrame جدید با DataFrame قبلی
    df = df.union(new_df)

    # نمایش DataFrame در Spark
    df.show(truncate=False)
    
    return df  # بازگرداندن DataFrame به روز شده

# تابع برای دسترسی به DataFrame
def get_df():
    return df

# قسمت main برای اجرای برنامه
if __name__ == "__main__":
    # ایجاد Consumer Kafka
    consumer = Consumer(kafka_conf)

    # فراخوانی تابع برای خواندن پیام‌ها از Kafka و پردازش آن‌ها
    read_from_kafka(consumer)

    # اگر df ساخته شد، نمایش آن
    if df is not None:
        print("\nDataFrame نهایی:")
        df.show(truncate=False)
    else:
        print("❌ هیچ داده‌ای دریافت نشده است.")
