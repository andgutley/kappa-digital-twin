import io
import json
import os
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any

import pandas as pd
import plotly.express as px
import streamlit as st
from fastavro import reader, schemaless_reader
from kafka import KafkaConsumer


KAFKA_BROKER = os.getenv("KAFKA_BROKER", "kafka:9092")

WEATHER_TOPIC = os.getenv("WEATHER_TOPIC", "weather-events")
TURBINE_TOPIC = os.getenv("TURBINE_TOPIC", "turbine-events")
ALERT_TOPIC = os.getenv("ALERT_TOPIC", "turbine-alerts")

WEATHER_SCHEMA_PATH = "/app/schemas/weather_event.avsc"
TURBINE_SCHEMA_PATH = "/app/schemas/turbine_event.avsc"

MAX_EVENTS = 300


def load_schema(path: str) -> dict[str, Any]:
    """Carga un esquema Avro desde un archivo JSON."""
    with open(path, "r", encoding="utf-8") as schema_file:
        return json.load(schema_file)


WEATHER_SCHEMA = load_schema(WEATHER_SCHEMA_PATH)
TURBINE_SCHEMA = load_schema(TURBINE_SCHEMA_PATH)


def decode_avro(data: bytes, schema: dict[str, Any]) -> dict[str, Any]:
    """
    Decodifica diferentes formatos Avro:
    - Avro Object Container File.
    - Confluent wire format.
    - Avro schemaless.
    """
    if not data:
        return {}

    # Avro Object Container File
    if data.startswith(b"Obj\x01"):
        records = list(reader(io.BytesIO(data)))
        return records[0] if records else {}

    # Confluent wire format:
    # byte mágico 0 + schema ID de 4 bytes
    if len(data) > 5 and data[0] == 0:
        data = data[5:]

    return schemaless_reader(io.BytesIO(data), schema)


def decode_message(
    topic: str,
    value: bytes,
) -> dict[str, Any]:
    """Selecciona el esquema adecuado según el topic."""
    try:
        if topic == WEATHER_TOPIC:
            record = decode_avro(value, WEATHER_SCHEMA)
        elif topic in (TURBINE_TOPIC, ALERT_TOPIC):
            record = decode_avro(value, TURBINE_SCHEMA)
        else:
            record = {}

        record["_topic"] = topic
        record["_received_at"] = datetime.now(timezone.utc).isoformat()

        return record

    except Exception as avro_error:
        # Por seguridad, intenta interpretar el mensaje como JSON.
        try:
            record = json.loads(value.decode("utf-8"))
            record["_topic"] = topic
            record["_received_at"] = datetime.now(timezone.utc).isoformat()
            return record
        except Exception:
            return {
                "_topic": topic,
                "_received_at": datetime.now(timezone.utc).isoformat(),
                "_decode_error": str(avro_error),
            }


class KafkaDataStore:
    """Mantiene en memoria los últimos eventos recibidos de Kafka."""

    def __init__(self) -> None:
        self.weather_events: deque = deque(maxlen=MAX_EVENTS)
        self.turbine_events: deque = deque(maxlen=MAX_EVENTS)
        self.alert_events: deque = deque(maxlen=MAX_EVENTS)

        self.connected = False
        self.last_error = ""
        self.lock = threading.Lock()

        self.thread = threading.Thread(
            target=self.consume,
            daemon=True,
        )
        self.thread.start()

    def consume(self) -> None:
        """Consume continuamente los tres topics de Kafka."""
        while True:
            try:
                consumer = KafkaConsumer(
                    WEATHER_TOPIC,
                    TURBINE_TOPIC,
                    ALERT_TOPIC,
                    bootstrap_servers=[KAFKA_BROKER],
                    auto_offset_reset="earliest",
                    enable_auto_commit=False,
                    group_id=None,
                    consumer_timeout_ms=1000,
                    value_deserializer=None,
                )

                self.connected = True
                self.last_error = ""

                while True:
                    records = consumer.poll(
                        timeout_ms=1000,
                        max_records=100,
                    )

                    for _, messages in records.items():
                        for message in messages:
                            event = decode_message(
                                message.topic,
                                message.value,
                            )

                            event["_partition"] = message.partition
                            event["_offset"] = message.offset

                            with self.lock:
                                if message.topic == WEATHER_TOPIC:
                                    self.weather_events.append(event)

                                elif message.topic == TURBINE_TOPIC:
                                    self.turbine_events.append(event)

                                elif message.topic == ALERT_TOPIC:
                                    self.alert_events.append(event)

            except Exception as error:
                self.connected = False
                self.last_error = str(error)
                time.sleep(5)

    def snapshot(self) -> tuple[list, list, list]:
        """Devuelve una copia segura de los datos."""
        with self.lock:
            return (
                list(self.weather_events),
                list(self.turbine_events),
                list(self.alert_events),
            )


@st.cache_resource
def get_store() -> KafkaDataStore:
    return KafkaDataStore()


def first_value(
    record: dict[str, Any],
    names: list[str],
    default: Any = None,
) -> Any:
    """Obtiene el primer campo existente entre varios nombres posibles."""
    for name in names:
        if name in record and record[name] is not None:
            return record[name]

    return default


def format_number(value: Any, decimals: int = 1) -> str:
    try:
        return f"{float(value):.{decimals}f}"
    except (TypeError, ValueError):
        return "Sin datos"


def prepare_turbine_dataframe(events: list[dict]) -> pd.DataFrame:
    rows = []

    for event in events:
        rows.append(
            {
                "fecha": first_value(
                    event,
                    [
                        "event_time",
                        "timestamp",
                        "event_timestamp",
                        "_received_at",
                    ],
                ),
                "turbina": first_value(
                    event,
                    ["turbine_id", "turbine", "id"],
                    "WT-001",
                ),
                "potencia_kw": first_value(
                    event,
                    [
                        "power_output_kw",
                        "power_kw",
                        "generated_power_kw",
                        "active_power_kw",
                    ],
                ),
                "temperatura_gondola_c": first_value(
                    event,
                    [
                        "nacelle_temperature_c",
                        "nacelle_temp_c",
                        "temperature_c",
                    ],
                ),
                "vibracion": first_value(
                    event,
                    [
                        "vibration_mm_s",
                        "vibration",
                        "vibration_level",
                    ],
                ),
                "velocidad_rotor_rpm": first_value(
                    event,
                    [
                        "rotor_speed_rpm",
                        "rotor_rpm",
                        "rpm",
                    ],
                ),
                "estado": first_value(
                    event,
                    ["status", "operating_status", "state"],
                    "UNKNOWN",
                ),
            }
        )

    df = pd.DataFrame(rows)

    if not df.empty:
        df["fecha"] = pd.to_datetime(
            df["fecha"],
            errors="coerce",
            utc=True,
        )

        for column in [
            "potencia_kw",
            "temperatura_gondola_c",
            "vibracion",
            "velocidad_rotor_rpm",
        ]:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce",
            )

        df = df.sort_values("fecha")

    return df


def prepare_weather_dataframe(events: list[dict]) -> pd.DataFrame:
    rows = []

    for event in events:
        current = event.get("current", {})
        rows.append(
            {
                "fecha": first_value(
                    event,
                    [
                        "event_time",
                        "timestamp",
                        "event_timestamp",
                        "_received_at",
                    ],
                ),
                "temperatura_c": first_value(
                    event,
                    [
                        "temperature_c",
                        "temperature_2m",
                        "temperature",
                    ],
            default=current.get("temperature_2m"),
                ),
                "humedad_pct": first_value(
                    event,
                    [
                        "relative_humidity_pct",
                        "relative_humidity_2m",
                        "humidity",
                    ],
            default=current.get("relative_humidity_2m"),
                ),
                "viento_kmh": first_value(
                    event,
                    [
                        "wind_speed_kmh",
                        "wind_speed_10m",
                        "wind_speed",
                    ],
            default=current.get("wind_speed_10m"),
                ),
                "direccion_viento": first_value(
                    event,
                    [
                        "wind_direction_deg",
                        "wind_direction_10m",
                    ],
            default=current.get("wind_direction_10m"),
                ),
            }
        )

    df = pd.DataFrame(rows)

    if not df.empty:
        df["fecha"] = pd.to_datetime(
            df["fecha"],
            errors="coerce",
            utc=True,
        )

        for column in [
            "temperatura_c",
            "humedad_pct",
            "viento_kmh",
            "direccion_viento",
        ]:
            df[column] = pd.to_numeric(
                df[column],
                errors="coerce",
            )

        df = df.sort_values("fecha")
        df = df.drop_duplicates(subset=["fecha"], keep="last")
        df = df.tail(30)

    return df


# ---------------------------------------------------------
# Configuración visual
# ---------------------------------------------------------

st.set_page_config(
    page_title="Kappa Wind Turbine Dashboard",
    page_icon="🌬️",
    layout="wide",
)

st.title("🌬️ Kappa Architecture — Wind Turbine Monitoring")

st.caption(
    "Dashboard en tiempo real alimentado directamente desde Apache Kafka"
)

store = get_store()

weather_events, turbine_events, alert_events = store.snapshot()

weather_df = prepare_weather_dataframe(weather_events)
turbine_df = prepare_turbine_dataframe(turbine_events)


# ---------------------------------------------------------
# Estado de conexión
# ---------------------------------------------------------

if store.connected:
    st.success(
        f"Conectado a Kafka: {KAFKA_BROKER}",
        icon="✅",
    )
else:
    st.warning(
        f"Esperando conexión con Kafka: {KAFKA_BROKER}",
        icon="⏳",
    )

    if store.last_error:
        with st.expander("Ver detalle del error"):
            st.code(store.last_error)


# ---------------------------------------------------------
# Últimos valores
# ---------------------------------------------------------

last_weather = weather_events[-1] if weather_events else {}
last_weather_current = last_weather.get("current", {})
last_turbine = turbine_events[-1] if turbine_events else {}

temperature = first_value(
    last_weather,
    [
        "temperature_c",
        "temperature_2m",
        "temperature",
    ],
    default=last_weather_current.get("temperature_2m"),
)

wind_speed = first_value(
    last_weather,
    [
        "wind_speed_kmh",
        "wind_speed_10m",
        "wind_speed",
    ],
    default=last_weather_current.get("wind_speed_10m"),
)

power = first_value(
    last_turbine,
    [
        "power_output_kw",
        "power_kw",
        "generated_power_kw",
        "active_power_kw",
    ],
)

status = first_value(
    last_turbine,
    [
        "status",
        "operating_status",
        "state",
    ],
    "Sin datos",
)

metric1, metric2, metric3, metric4 = st.columns(4)

metric1.metric(
    "🌡️ Temperatura exterior",
    f"{format_number(temperature)} °C",
)

metric2.metric(
    "💨 Velocidad del viento",
    f"{format_number(wind_speed)} km/h",
)

metric3.metric(
    "⚡ Potencia generada",
    f"{format_number(power)} kW",
)

metric4.metric(
    "🔧 Estado de la turbina",
    str(status),
)


# ---------------------------------------------------------
# Gráficos de turbina
# ---------------------------------------------------------

st.subheader("📈 Comportamiento de la turbina")

left_chart, right_chart = st.columns(2)

with left_chart:
    if (
        not turbine_df.empty
        and turbine_df["potencia_kw"].notna().any()
    ):
        power_chart = px.line(
            turbine_df.dropna(subset=["fecha", "potencia_kw"]),
            x="fecha",
            y="potencia_kw",
            title="Potencia generada",
            markers=True,
            labels={
                "fecha": "Fecha y hora",
                "potencia_kw": "Potencia (kW)",
            },
        )

        st.plotly_chart(
            power_chart,
            use_container_width=True,
        )
    else:
        st.info("Esperando datos de potencia desde turbine-events.")

with right_chart:
    if (
        not turbine_df.empty
        and turbine_df["temperatura_gondola_c"].notna().any()
    ):
        temperature_chart = px.line(
            turbine_df.dropna(
                subset=["fecha", "temperatura_gondola_c"]
            ),
            x="fecha",
            y="temperatura_gondola_c",
            title="Temperatura de la góndola",
            markers=True,
            labels={
                "fecha": "Fecha y hora",
                "temperatura_gondola_c": "Temperatura (°C)",
            },
        )

        temperature_chart.add_hline(
            y=60,
            line_dash="dash",
            annotation_text="Límite de alerta: 60 °C",
        )

        st.plotly_chart(
            temperature_chart,
            use_container_width=True,
        )
    else:
        st.info(
            "Esperando temperatura de góndola desde turbine-events."
        )


# ---------------------------------------------------------
# Gráficos meteorológicos
# ---------------------------------------------------------

st.subheader("🌦️ Condiciones meteorológicas")

weather_col1, weather_col2 = st.columns(2)

with weather_col1:
    if (
        not weather_df.empty
        and weather_df["temperatura_c"].notna().any()
    ):
        weather_temperature_chart = px.line(
            weather_df.dropna(
                subset=["fecha", "temperatura_c"]
            ),
            x="fecha",
            y="temperatura_c",
            title="Temperatura exterior",
            markers=True,
            labels={
                "fecha": "Fecha y hora",
                "temperatura_c": "Temperatura (°C)",
            },
        )

        st.plotly_chart(
            weather_temperature_chart,
            use_container_width=True,
        )
    else:
        st.info("Esperando datos desde weather-events.")

with weather_col2:
    if (
        not weather_df.empty
        and weather_df["viento_kmh"].notna().any()
    ):
        wind_chart = px.line(
            weather_df.dropna(
                subset=["fecha", "viento_kmh"]
            ),
            x="fecha",
            y="viento_kmh",
            title="Velocidad del viento",
            markers=True,
            labels={
                "fecha": "Fecha y hora",
                "viento_kmh": "Velocidad (km/h)",
            },
        )

        st.plotly_chart(
            wind_chart,
            use_container_width=True,
        )
    else:
        st.info("Esperando datos de viento desde weather-events.")


# ---------------------------------------------------------
# Alertas
# ---------------------------------------------------------

st.subheader("🚨 Alertas")

if alert_events:
    alerts_df = pd.DataFrame(alert_events)
    st.error(
        f"Se han recibido {len(alert_events)} alertas.",
        icon="🚨",
    )

    st.dataframe(
        alerts_df.tail(20),
        use_container_width=True,
        hide_index=True,
    )
else:
    st.success(
        "No hay alertas recientes.",
        icon="✅",
    )


# ---------------------------------------------------------
# Últimos eventos
# ---------------------------------------------------------

st.subheader("📋 Últimos eventos de la turbina")

if turbine_df.empty:
    st.info("Todavía no se han recibido eventos de turbina.")
else:
    st.dataframe(
        turbine_df.sort_values(
            "fecha",
            ascending=False,
        ).head(20),
        use_container_width=True,
        hide_index=True,
    )


# ---------------------------------------------------------
# Información del pipeline
# ---------------------------------------------------------

with st.expander("Información técnica del pipeline"):
    st.write(
        {
            "Kafka broker": KAFKA_BROKER,
            "Topic meteorológico": WEATHER_TOPIC,
            "Topic de turbina": TURBINE_TOPIC,
            "Topic de alertas": ALERT_TOPIC,
            "Eventos meteorológicos en memoria": len(
                weather_events
            ),
            "Eventos de turbina en memoria": len(
                turbine_events
            ),
            "Alertas en memoria": len(alert_events),
        }
    )


# Actualización automática de la página.
time.sleep(5)
st.rerun()
