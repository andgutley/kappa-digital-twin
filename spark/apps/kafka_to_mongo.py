import os
from datetime import datetime, timezone
from io import BytesIO

from fastavro import reader
from pymongo import MongoClient
from pyspark.sql import SparkSession


KAFKA_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

MONGO_URI = os.getenv(
    "MONGO_URI",
    "mongodb://admin:AndreaMongo2026!@mongodb:27017/?authSource=admin",
)

MONGO_DATABASE = "kappa"

PARQUET_BASE_PATH = os.getenv(
    "PARQUET_BASE_PATH",
    "/opt/spark/data/parquet",
)


def decode_avro(value: bytes) -> list[dict]:
    """Decodifica un mensaje Avro Object Container File."""
    with BytesIO(bytes(value)) as buffer:
        return [dict(record) for record in reader(buffer)]


def write_parquet(
    spark: SparkSession,
    documents: list[dict],
    output_path: str,
    batch_id: int,
    data_type: str,
) -> None:
    """Convierte los documentos en un DataFrame y los guarda en Parquet."""
    if not documents:
        return

    parquet_documents = []

    for document in documents:
        parquet_document = dict(document)

        parquet_document.pop("_id", None)

        ingestion_time = parquet_document.get("spark_ingestion_time")

        if isinstance(ingestion_time, datetime):
            parquet_document["spark_ingestion_time"] = (
                ingestion_time.isoformat()
            )

        parquet_documents.append(parquet_document)

    parquet_df = spark.createDataFrame(parquet_documents)

    (
        parquet_df.write
        .mode("append")
        .parquet(output_path)
    )

    print(
        f"Batch {batch_id}: "
        f"{len(parquet_documents)} {data_type} guardados en Parquet",
        flush=True,
    )


def write_batch(batch_df, batch_id: int) -> None:
    """Guarda cada microbatch en MongoDB y en formato Parquet."""
    rows = batch_df.select("topic", "value").collect()

    if not rows:
        return

    weather_documents = []
    turbine_documents = []

    for row in rows:
        try:
            records = decode_avro(row["value"])

            for record in records:
                record["spark_batch_id"] = batch_id
                record["spark_ingestion_time"] = datetime.now(
                    timezone.utc
                )

                if row["topic"] == "weather-events":
                    weather_documents.append(record)

                elif row["topic"] == "turbine-events":
                    turbine_documents.append(record)

        except Exception as error:
            print(
                f"Error decodificando topic={row['topic']}: {error}",
                flush=True,
            )

    client = MongoClient(MONGO_URI)

    try:
        database = client[MONGO_DATABASE]

        if weather_documents:
            database["weather_events_spark"].insert_many(
                weather_documents
            )
            print(
                f"Batch {batch_id}: "
                f"{len(weather_documents)} weather insertados en MongoDB",
                flush=True,
            )

        if turbine_documents:
            database["turbine_events_spark"].insert_many(
                turbine_documents
            )
            print(
                f"Batch {batch_id}: "
                f"{len(turbine_documents)} turbine insertados en MongoDB",
                flush=True,
            )

    finally:
        client.close()

    spark = batch_df.sparkSession

    write_parquet(
        spark=spark,
        documents=weather_documents,
        output_path=f"{PARQUET_BASE_PATH}/weather",
        batch_id=batch_id,
        data_type="weather",
    )

    write_parquet(
        spark=spark,
        documents=turbine_documents,
        output_path=f"{PARQUET_BASE_PATH}/turbine",
        batch_id=batch_id,
        data_type="turbine",
    )


def main() -> None:
    spark = (
        SparkSession.builder
        .appName("KappaKafkaToMongoAndParquet")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_SERVERS)
        .option(
            "subscribe",
            "weather-events,turbine-events",
        )
        .option("startingOffsets", "latest")
        .load()
    )

    query = (
        kafka_stream.writeStream
        .foreachBatch(write_batch)
        .option(
            "checkpointLocation",
            "/opt/spark/checkpoints/kafka-to-mongo",
        )
        .start()
    )

    print(
        "Spark escuchando weather-events y turbine-events "
        "y guardando en MongoDB y Parquet...",
        flush=True,
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
