# Arquitectura del proyecto

## Nombre

Kappa Digital Twin Pipeline

---

## Objetivo

Desarrollar un pipeline de datos en tiempo real basado en una arquitectura Kappa que integre dos fuentes de información:

- API meteorológica Open-Meteo.
- Gemelo digital simulado de un aerogenerador.

El sistema procesará los eventos mediante Apache Kafka y Apache Spark Structured Streaming, almacenando la información tanto para consulta inmediata como para análisis histórico.

---

# Arquitectura

```
Open-Meteo API
        │
        │
        ▼
   Apache NiFi
        ▲
        │
Gemelo Digital Fake
 (Python + Faker)
        │
        ▼
      Apache Kafka
        (KRaft)
        │
        ▼
Spark Structured Streaming
        │
        ├────────► MongoDB
        │
        └────────► Parquet
```

---

# Tecnologías

- Python
- Faker
- Apache NiFi
- Apache Kafka (KRaft)
- Imagen oficial de Apache Spark con soporte para Python
- Apache Spark Structured Streaming
- Apache Avro
- Apache Parquet
- MongoDB
- Docker Compose

---

# Flujo de datos

## Fuente 1

Open-Meteo proporciona información meteorológica en tiempo real.

---

## Fuente 2

El gemelo digital genera eventos simulados de un aerogenerador.

---

## Ingesta

Apache NiFi unifica ambas fuentes y las transforma al formato Avro.

---

## Streaming

Apache Kafka recibe todos los eventos.

Spark Structured Streaming consume los mensajes publicados.

---

## Persistencia

Los datos procesados se almacenan en:

- MongoDB para consulta rápida.
- Archivos Parquet para almacenamiento histórico.

---

# Objetivos del proyecto

- Implementar una arquitectura Kappa.
- Procesar eventos en tiempo real.
- Integrar múltiples fuentes de datos.
- Utilizar Apache Avro para el intercambio de eventos.
- Almacenar información histórica mediante Apache Parquet.
- Diseñar un proyecto reproducible mediante Docker Compose.
- Publicar el proyecto completo en GitHub.

---

# Estructura del repositorio

```
kappa-digital-twin/

README.md
docker-compose.yml
.env.example

docs/
schemas/
producer/
spark/
nifi/
mongo/
scripts/
tests/
```

---

# Estado

- [x] Diseño de arquitectura
- [ ] Docker Compose
- [ ] Kafka
- [ ] NiFi
- [ ] Productor del gemelo digital
- [ ] API Open-Meteo
- [ ] Spark Streaming
- [ ] MongoDB
- [ ] Parquet
- [ ] Dashboard
