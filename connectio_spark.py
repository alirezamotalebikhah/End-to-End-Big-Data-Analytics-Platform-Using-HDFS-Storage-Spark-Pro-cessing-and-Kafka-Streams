from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("Taxi Analysis") \
    .getOrCreate()

# خواندن داده از HDFS
df = spark.read.csv("hdfs://172.18.0.7:9000/user/hadoop/taxi-data/green_tripdata_2025-01.csv", header=True, inferSchema=True)


df.show(5)

