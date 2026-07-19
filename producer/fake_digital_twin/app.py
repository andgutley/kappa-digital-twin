import json
import logging
import os
import time
from io import BytesIO

from fastavro import parse_schema, writer
from kafka import KafkaProducer

from generator import WindTurbineSimulator


LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()

EVENT_INTERVAL_SECONDS = float(
    os.getenv("EVENT_INTERVAL_SECONDS", "5")
)

TURBINE_ID = os.getenv(
    "TURBINE_ID",
    "WT-001",
)

LOCATION_ID = os.getenv(
    "LOCATION_ID",
    "barakaldo-wind-farm",
)

INITIAL_WIND_SPEED_MS = float(
    os.getenv("INITIAL_WIND_SPEED_MS", "8.0")
)

KAFKA_BOOTSTRAP_SERVERS = os.getenv(
    "KAFKA_BOOTSTRAP_SERVERS",
    "kafka:9092",
)

KAFKA_TOPIC = os.getenv(
    "KAFKA_TOPIC",
    "turbine-events",
)

SCHEMA_PATH = "/app/schemas/turbine_event.avsc"


logging.basicConfig(
    level=LOG_LEVEL,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def main() -> None:
    simulator = WindTurbineSimulator(
        turbine_id=TURBINE_ID,
        location_id=LOCATION_ID,
        initial_wind_speed_ms=INITIAL_WIND_SPEED_MS,
    )

    with open(
        SCHEMA_PATH,
        "r",
        encoding="utf-8",
    ) as schema_file:
        avro_schema = parse_schema(
            json.load(schema_file)
        )

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    )

    logger.info(
        "Iniciando gemelo digital: turbine_id=%s, "
        "location_id=%s, intervalo=%ss, topic=%s",
        TURBINE_ID,
        LOCATION_ID,
        EVENT_INTERVAL_SECONDS,
        KAFKA_TOPIC,
    )

    try:
        while True:
            event = simulator.generate_event()
            event_dict = event.to_dict()

            buffer = BytesIO()

            writer(
                buffer,
                avro_schema,
                [event_dict],
            )

            producer.send(
                KAFKA_TOPIC,
                value=buffer.getvalue(),
            )

            producer.flush()

            logger.info(
                json.dumps(
                    event_dict,
                    ensure_ascii=False,
                )
            )

            time.sleep(EVENT_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info(
            "Gemelo digital detenido por el usuario."
        )

    finally:
        producer.flush()
        producer.close()


if __name__ == "__main__":
    main()
