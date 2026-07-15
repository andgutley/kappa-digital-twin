import json
import logging
import os
import time

from generator import WindTurbineSimulator


LOG_LEVEL = os.getenv("LOG_LEVEL", "INFO").upper()
EVENT_INTERVAL_SECONDS = float(
    os.getenv("EVENT_INTERVAL_SECONDS", "5")
)
TURBINE_ID = os.getenv("TURBINE_ID", "WT-001")
LOCATION_ID = os.getenv(
    "LOCATION_ID",
    "barakaldo-wind-farm",
)
INITIAL_WIND_SPEED_MS = float(
    os.getenv("INITIAL_WIND_SPEED_MS", "8.0")
)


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

    logger.info(
        "Iniciando gemelo digital: turbine_id=%s, location_id=%s, "
        "intervalo=%ss",
        TURBINE_ID,
        LOCATION_ID,
        EVENT_INTERVAL_SECONDS,
    )

    try:
        while True:
            event = simulator.generate_event()

            logger.info(
                json.dumps(
                    event.to_dict(),
                    ensure_ascii=False,
                )
            )

            time.sleep(EVENT_INTERVAL_SECONDS)

    except KeyboardInterrupt:
        logger.info(
            "Gemelo digital detenido por el usuario."
        )


if __name__ == "__main__":
    main()
