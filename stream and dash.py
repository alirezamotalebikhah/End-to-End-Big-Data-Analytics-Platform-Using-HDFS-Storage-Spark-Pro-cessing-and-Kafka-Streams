import dash
from dash import dcc, html
import plotly.express as px
import json
from confluent_kafka import Consumer, KafkaError
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, IntegerType, FloatType, StringType
import dash_daq as daq
import threading

app = dash.Dash(__name__)

spark = SparkSession.builder \
    .appName("Kafka-Spark-Integration") \
    .getOrCreate()

kafka_conf = {
    'bootstrap.servers': 'localhost:29092',
    'group.id': 'simple_reader',
    'auto.offset.reset': 'latest',
    'enable.auto.commit': False,
}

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

df = spark.createDataFrame([], schema)

latest_data = {}

def read_from_kafka(consumer):
    global latest_data
    consumer.subscribe(['taxi_trips'])

    try:
        while True:
            msg = consumer.poll(timeout=1.0)

            if msg is None:
                continue

            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Error: {msg.error()}")
                continue

            try:
                message_json = msg.value().decode('utf-8')
                message_data = json.loads(message_json)

                latest_data = {
                    'trip_distance': message_data['trip_distance'],
                    'fare_amount': message_data['fare_amount']
                }

            except json.JSONDecodeError as e:
                print(f"Error converting message to JSON: {e}")
                continue
            except Exception as e:
                print(f"Error processing message: {e}")
                continue

    except KeyboardInterrupt:
        print("\nStopped")
    finally:
        consumer.close()

def process_with_spark(message_data, df):
    new_df = spark.createDataFrame([message_data], schema=schema)
    df = df.union(new_df)
    return df

@app.callback(
    [dash.Output('live-update-graph', 'figure'),
     dash.Output('live-update-text', 'children')],
    [dash.Input('interval-component', 'n_intervals')]
)
def update_graph(n):
    if latest_data:
        fig = px.scatter(
            x=[latest_data['trip_distance']], 
            y=[latest_data['fare_amount']],
            labels={'x': 'Trip Distance', 'y': 'Fare Amount'},
            title="Trip Distance vs Fare Amount"
        )

        text = f"Trip Distance: {latest_data['trip_distance']} miles\nFare Amount: ${latest_data['fare_amount']:.2f}"
        
        return fig, text
    
    return {}, "Waiting for data..."

app.layout = html.Div([
    html.H1("Live Data Received"),
    
    dcc.Graph(
        id='live-update-graph',
    ),
    
    html.Div([
        html.H3("Latest Data:"),
        html.Pre(id='live-update-text', style={'white-space': 'pre-wrap'})
    ]),

    dcc.Interval(
        id='interval-component',
        interval=1*1000,
        n_intervals=0
    )
])

if __name__ == "__main__":
    consumer = Consumer(kafka_conf)

    kafka_thread = threading.Thread(target=read_from_kafka, args=(consumer,))
    kafka_thread.start()

    app.run(debug=True, host="0.0.0.0", port=8050, use_reloader=False)

    kafka_thread.join()