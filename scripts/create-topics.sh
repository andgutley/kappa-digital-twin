#!/usr/bin/env bash

set -u

KAFKA_CONTAINER="${KAFKA_CONTAINER:-kappa-kafka}"
BOOTSTRAP_SERVER="${BOOTSTRAP_SERVER:-kafka:9092}"
MAX_ATTEMPTS=3
RETRY_DELAY=5
COMMAND_TIMEOUT=30

topics=(
  "weather-events"
  "turbine-events"
  "turbine-alerts"
)

for topic in "${topics[@]}"; do
  echo "Comprobando topic: ${topic}"

  if timeout "${COMMAND_TIMEOUT}s" docker exec "${KAFKA_CONTAINER}" \
    /opt/kafka/bin/kafka-topics.sh \
    --bootstrap-server "${BOOTSTRAP_SERVER}" \
    --list 2>/dev/null | grep -Fxq "${topic}"; then

    echo "Topic ya existente: ${topic}"
    continue
  fi

  created=false

  for attempt in $(seq 1 "${MAX_ATTEMPTS}"); do
    echo "Creando ${topic} — intento ${attempt}/${MAX_ATTEMPTS}"

    if timeout "${COMMAND_TIMEOUT}s" docker exec "${KAFKA_CONTAINER}" \
      /opt/kafka/bin/kafka-topics.sh \
      --bootstrap-server "${BOOTSTRAP_SERVER}" \
      --create \
      --if-not-exists \
      --topic "${topic}" \
      --partitions 1 \
      --replication-factor 1; then

      echo "Topic disponible: ${topic}"
      created=true
      break
    fi

    echo "La operación falló o superó ${COMMAND_TIMEOUT}s."
    sleep "${RETRY_DELAY}"
  done

  if [ "${created}" = false ]; then
    echo "ERROR: no se pudo comprobar o crear ${topic}."
    exit 1
  fi
done

echo
echo "Topics disponibles:"

timeout "${COMMAND_TIMEOUT}s" docker exec "${KAFKA_CONTAINER}" \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server "${BOOTSTRAP_SERVER}" \
  --list
