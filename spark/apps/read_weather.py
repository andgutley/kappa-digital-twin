import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import col


KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)


spark = (
    SparkSession.builder
    .appName("WeatherKafkaReader")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")


weather_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
    .option("subscribe", "weather-events")
    .option("startingOffsets", "latest")
    .load()
)


weather_values = weather_raw.select(
    col("value").alias("avro_value"),
    col("timestamp").alias("kafka_timestamp"),
    col("partition"),
    col("offset"),
)


query = (
    weather_values.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .option(
        "checkpointLocation",
        "/opt/spark/checkpoints/weather-console",
    )
    .start()
)


query.awaitTermination()
