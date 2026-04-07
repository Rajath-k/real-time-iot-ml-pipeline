from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pymongo import MongoClient

spark = (SparkSession.builder
    .appName("iot-stream")
    .config("spark.sql.shuffle.partitions", "3")
    .getOrCreate())

spark.sparkContext.setLogLevel("ERROR")

schema = StructType([
    StructField("building_id", StringType()),
    StructField("device_id", StringType()),
    StructField("timestamp", StringType()),
    StructField("temperature", DoubleType()),
    StructField("humidity", DoubleType()),
    StructField("pressure", DoubleType()),
    StructField("air_quality", IntegerType())
])

df = spark.readStream.format("kafka") \
    .option("kafka.bootstrap.servers", "kafka:9092") \
    .option("subscribe", "sensor-data") \
    .option("startingOffsets", "latest") \
    .load()

parsed = df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*")

df2 = parsed \
    .withColumn("event_time", to_timestamp(col("timestamp"))) \
    .withWatermark("event_time", "1 minute") \
    .withColumn("hour", hour(col("event_time")))

agg_df = df2.groupBy(
    window(col("event_time"), "1 minute"),
    col("building_id")
).agg(
    avg("temperature").alias("avg_temp"),
    avg("humidity").alias("avg_humidity"),
    avg("pressure").alias("avg_pressure")
).withColumn("window_start", col("window.start")) \
 .withColumn("window_end", col("window.end")) \
 .drop("window")

anomaly_df = df2.filter(col("temperature") > 38)

def write_to_mongo(df, epoch_id, collection):
    records = [row.asDict() for row in df.collect()]
    if records:
        client = MongoClient("mongodb://mongo:27017")
        client["iot_db"][collection].insert_many(records)
        client.close()

df2.writeStream \
    .foreachBatch(lambda df, eid: write_to_mongo(df, eid, "raw_sensor_data")) \
    .option("checkpointLocation", "/tmp/chk/raw") \
    .trigger(processingTime="10 seconds") \
    .start()

agg_df.writeStream \
    .foreachBatch(lambda df, eid: write_to_mongo(df, eid, "aggregates")) \
    .option("checkpointLocation", "/tmp/chk/agg") \
    .outputMode("append") \
    .trigger(processingTime="30 seconds") \
    .start()

anomaly_df.writeStream \
    .foreachBatch(lambda df, eid: write_to_mongo(df, eid, "anomalies")) \
    .option("checkpointLocation", "/tmp/chk/anomaly") \
    .trigger(processingTime="10 seconds") \
    .start()

spark.streams.awaitAnyTermination()