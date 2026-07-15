# Kappa Digital Twin Pipeline

Pipeline de datos en tiempo real basado en una arquitectura Kappa.

## Objetivo

Integrar dos fuentes de datos:

- API meteorológica.
- Gemelo digital simulado.

Los datos serán ingeridos mediante Apache NiFi, enviados a Kafka en formato Avro, procesados con Spark Structured Streaming y almacenados en MongoDB y Parquet.

## Arquitectura

```text
API meteorológica ───────┐
                         ▼
                    Apache NiFi
                         ▲
Gemelo digital simulado ─┘
                         │
                       Avro
                         ▼
                 Apache Kafka (KRaft)
                         │
                         ▼
           Spark Structured Streaming
                  │              │
                  ▼              ▼
              MongoDB         Parquet
```

## Tecnologías

- Docker Compose
- Apache NiFi
- Apache Kafka (KRaft)
- Apache Spark
- Apache Avro
- Apache Parquet
- MongoDB
- Python

## Estado

- [x] Estructura del proyecto
- [ ] Docker Compose
- [ ] NiFi
- [ ] Kafka
- [ ] Spark
- [ ] MongoDB
- [ ] Dashboard
