import dash
from dash import dcc, html
from dash.dependencies import Input, Output
import pandas as pd
import plotly.express as px
from confluent_kafka import Consumer, KafkaError
import json
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_timestamp
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType
from threading import Thread
import time

# ایجاد Dash app
app = dash.Dash(__name__)

# ایجاد Spark Session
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
df = None

# خواندن داده‌ها از Kafka
def read_from_kafka(consumer):
    global df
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

                # اضافه کردن داده‌ها به DataFrame
                df = process_with_spark(message_data)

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
def process_with_spark(message_data):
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

    # نمایش DataFrame در Spark
    new_df.show(truncate=False)

    return new_df  # بازگرداندن DataFrame

# تابع برای محاسبه میانگین
def calculate_averages(df):
    # محاسبه میانگین ستون‌های trip_distance و fare_amount
    if df is not None:
        trip_distance_avg = df.agg({'trip_distance': 'avg'}).collect()[0][0]
        fare_amount_avg = df.agg({'fare_amount': 'avg'}).collect()[0][0]
        return trip_distance_avg, fare_amount_avg
    return 0, 0

# قسمت main برای اجرای برنامه
if __name__ == "__main__":
    # ایجاد Consumer Kafka
    consumer = Consumer(kafka_conf)

    # فراخوانی تابع برای خواندن پیام‌ها از Kafka و پردازش آن‌ها
    kafka_thread = Thread(target=read_from_kafka, args=(consumer,))
    kafka_thread.start()

    # تنظیم داشبورد
    app.layout = html.Div([
        html.H1('Live Average Trip Data'),
        html.Div([
            html.Div([
                html.H3('Average Trip Distance'),
                html.H4(id='avg-trip-distance', children='0')
            ]),
            html.Div([
                html.H3('Average Fare Amount'),
                html.H4(id='avg-fare-amount', children='0')
            ])
        ], style={'display': 'flex', 'flexDirection': 'row'}),
    ])

    # Callbacks for live updates of averages
    @app.callback(
        [Output('avg-trip-distance', 'children'),
         Output('avg-fare-amount', 'children')],
        [Input('interval-component', 'n_intervals')]
    )
    def update_avg(n):
        trip_distance_avg, fare_amount_avg = calculate_averages(df)
        return trip_distance_avg, fare_amount_avg

    # Update every second
    app.layout = html.Div([
        html.H1('Live Average Trip Data'),
        html.Div([
            html.Div([
                html.H3('Average Trip Distance'),
                html.H4(id='avg-trip-distance', children='0')
            ]),
            html.Div([
                html.H3('Average Fare Amount'),
                html.H4(id='avg-fare-amount', children='0')
            ])
        ], style={'display': 'flex', 'flexDirection': 'row'}),
        dcc.Interval(
            id='interval-component',
            interval=1000,  # update every second
            n_intervals=0
        )
    ])

    # اجرای برنامه Dash
    app.run(debug=True, use_reloader=False)
