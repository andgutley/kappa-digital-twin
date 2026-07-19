# Kappa Digital Twin Pipeline

Sistema de procesamiento de datos en tiempo real basado en una **arquitectura Kappa**, diseñado para integrar, procesar, almacenar y visualizar eventos procedentes de múltiples fuentes de información.

> **Proyecto académico desarrollado como implementación práctica de una arquitectura Big Data basada en procesamiento continuo de eventos mediante Apache Kafka y Spark Structured Streaming.**

---

## 📋 Información del proyecto

| Característica | Descripción |
|----------------|-------------|
| Arquitectura | Kappa |
| Tipo de procesamiento | Streaming |
| Lenguaje principal | Python |
| Orquestación | Apache NiFi |
| Broker de mensajería | Apache Kafka (KRaft) |
| Procesamiento | Spark Structured Streaming |
| Serialización | Apache Avro |
| Almacenamiento | MongoDB + Apache Parquet |
| Visualización | Streamlit |
| Contenedorización | Docker Compose |

---

# 1. Descripción

**Kappa Digital Twin Pipeline** implementa una arquitectura Kappa para el procesamiento continuo de eventos en tiempo real.

El sistema integra dos fuentes de datos independientes:

- **Open-Meteo API**, que proporciona información meteorológica en tiempo real.
- **Fake Digital Twin**, un productor desarrollado en Python que simula el comportamiento de un aerogenerador.

Los eventos generados por ambas fuentes son serializados mediante **Apache Avro**, distribuidos a través de **Apache Kafka** y procesados por **Spark Structured Streaming**. Durante el procesamiento, los datos se almacenan simultáneamente en **MongoDB** y **Apache Parquet**, permitiendo tanto la consulta inmediata como el análisis posterior.

Finalmente, un dashboard desarrollado con **Streamlit** permite visualizar en tiempo real el estado del sistema y los eventos procesados.

---

# 2. Objetivos

El objetivo principal del proyecto es desarrollar un pipeline completo de procesamiento de datos en streaming utilizando tecnologías ampliamente empleadas en entornos Big Data.

Los objetivos específicos son:

- Implementar una arquitectura Kappa para el procesamiento continuo de eventos.
- Integrar múltiples fuentes de datos en tiempo real.
- Transformar y serializar los eventos utilizando Apache Avro.
- Distribuir los datos mediante Apache Kafka.
- Procesar los eventos utilizando Spark Structured Streaming.
- Persistir la información tanto en MongoDB como en Apache Parquet.
- Visualizar los eventos mediante un dashboard desarrollado con Streamlit.

---

# 3. Arquitectura del sistema

La solución implementa una arquitectura **Kappa**, donde toda la información es tratada como un flujo continuo de eventos (*streaming*). Los datos procedentes de diferentes fuentes convergen en Apache Kafka, que actúa como plataforma central de mensajería. A partir de este punto, Spark Structured Streaming consume ambos flujos y realiza su procesamiento y persistencia.

En esta arquitectura:

- Los datos meteorológicos son obtenidos desde **Open-Meteo API** mediante **Apache NiFi**, donde se transforman de JSON a Avro antes de publicarse en Kafka.
- El **Fake Digital Twin** genera eventos de un aerogenerador y los publica directamente en Kafka.
- **Spark Structured Streaming** consume ambos topics y persiste los datos tanto en MongoDB como en Apache Parquet.
- **Streamlit** consume los eventos publicados en Kafka para visualizar el comportamiento del sistema en tiempo real.

> **Decisión de diseño:** Se adopta una arquitectura Kappa porque permite tratar toda la información como un flujo continuo de eventos, eliminando la necesidad de mantener pipelines independientes para datos históricos y datos en tiempo real. Esto simplifica la arquitectura y facilita su mantenimiento.

## Diagrama de arquitectura

> *(Se incorporará un diagrama gráfico de la arquitectura en la versión final del proyecto.)*

```text
                    ┌──────────────────────┐
                    │    Open-Meteo API    │
                    └──────────┬───────────┘
                               │
                               ▼
                     ┌────────────────────┐
                     │    Apache NiFi     │
                     │   JSON → Avro      │
                     └──────────┬─────────┘
                                │
                                ▼
                 Kafka Topic: weather-events
                                ▲
                                │
                    ┌───────────┴───────────┐
                    │   Fake Digital Twin   │
                    │   (Python Producer)   │
                    └───────────────────────┘
                                │
                                ▼
                     ┌────────────────────┐
                     │ Apache Kafka KRaft │
                     └──────────┬─────────┘
                                │
                                ▼
             ┌────────────────────────────────┐
             │ Spark Structured Streaming     │
             └──────────┬───────────────┬─────┘
                        │               │
                        ▼               ▼
                  MongoDB          Apache Parquet
                        │
                        ▼
                 Streamlit Dashboard
```

## Componentes del sistema

| Componente | Función |
|------------|----------|
| Open-Meteo API | Obtiene datos meteorológicos en tiempo real. |
| Apache NiFi | Orquesta la ingesta, transforma JSON a Avro y publica los eventos meteorológicos en Kafka. |
| Fake Digital Twin | Simula el funcionamiento de un aerogenerador y genera eventos continuamente. |
| Apache Kafka (KRaft) | Plataforma de mensajería que centraliza ambos flujos de eventos. |
| Spark Structured Streaming | Consume los eventos y realiza el procesamiento en streaming. |
| MongoDB | Almacenamiento documental para consultas rápidas. |
| Apache Parquet | Almacenamiento columnar optimizado para análisis posteriores. |
| Streamlit | Dashboard para la visualización de los datos en tiempo real. |

---
# 4. Flujo del pipeline

El funcionamiento del sistema puede resumirse en las siguientes etapas:

### 1. Ingesta de datos meteorológicos

Apache NiFi realiza peticiones periódicas a la API de **Open-Meteo**, obtiene la información meteorológica en formato JSON y la transforma a **Apache Avro** antes de publicarla en el topic `weather-events` de Apache Kafka.

### 2. Generación de eventos del gemelo digital

Un productor desarrollado en Python simula el comportamiento de un aerogenerador generando eventos de forma continua. Estos eventos se serializan en formato Avro y se publican en el topic `turbine-events`.

### 3. Distribución mediante Apache Kafka

Apache Kafka actúa como plataforma central de mensajería, desacoplando los productores de los consumidores y permitiendo que múltiples aplicaciones puedan procesar los mismos eventos de forma independiente.

### 4. Procesamiento con Spark Structured Streaming

Spark consume simultáneamente los topics `weather-events` y `turbine-events`, deserializa los mensajes y procesa cada microbatch conforme llegan nuevos eventos.

### 5. Persistencia de los datos

Durante cada microbatch, Spark realiza una doble persistencia:

- Inserta los eventos procesados en **MongoDB**, donde quedan disponibles para consultas rápidas.
- Guarda los mismos eventos en archivos **Apache Parquet** comprimidos con Snappy, optimizados para análisis posteriores.

### 6. Visualización

El dashboard desarrollado con **Streamlit** consume los eventos publicados en Kafka y muestra en tiempo real la información meteorológica y los datos generados por el gemelo digital.

---

## Resumen del flujo

```text
Open-Meteo API
        │
        ▼
   Apache NiFi
(JSON → Avro)
        │
        ▼
weather-events ───────────────┐
                              │
                              ▼
                        Apache Kafka
                              ▲
                              │
turbine-events ◄──────── Fake Digital Twin
                              │
                              ▼
              Spark Structured Streaming
                    │                │
                    ▼                ▼
               MongoDB         Apache Parquet
                    │
                    ▼
             Streamlit Dashboard
```

---
# 5. Tecnologías utilizadas

| Tecnología | Función dentro del proyecto |
|------------|-----------------------------|
| Python | Desarrollo del productor del gemelo digital y componentes auxiliares. |
| Apache NiFi | Ingesta de datos meteorológicos y transformación de JSON a Avro. |
| Apache Kafka (KRaft) | Plataforma de mensajería para el intercambio de eventos en streaming. |
| Apache Avro | Serialización de los eventos intercambiados entre los componentes del sistema. |
| Spark Structured Streaming | Procesamiento continuo de los eventos procedentes de Kafka. |
| MongoDB | Almacenamiento documental de los eventos procesados. |
| Apache Parquet | Almacenamiento columnar para análisis y conservación de datos. |
| Streamlit | Dashboard para la visualización de los datos en tiempo real. |
| Docker Compose | Orquestación de todos los servicios del proyecto mediante contenedores. |

---
# 6. Estructura del proyecto

El proyecto está organizado en distintos módulos, cada uno con una responsabilidad específica dentro del pipeline.

```text
kappa-digital-twin/
│
├── dashboard/
│   ├── app.py                 # Dashboard desarrollado con Streamlit
│   ├── Dockerfile
│   └── requirements.txt
│
├── docs/
│   ├── arquitectura.md        # Documentación técnica de la arquitectura
│   ├── modelo-datos.md        # Modelo de datos y esquemas Avro
│   └── PLAN.md                # Planificación y seguimiento del proyecto
│
├── schemas/
│   ├── weather_event.avsc
│   └── turbine_event.avsc
│
├── scripts/
│   └── create-topics.sh       # Creación automática de topics de Kafka
│
├── spark/
│   ├── Dockerfile
│   └── apps/
│
├── data/
│   ├── parquet/
│   └── checkpoints/
│
├── docker-compose.yml
├── .env.example
├── .gitignore
└── README.md
```

### Descripción de los directorios

| Directorio | Descripción |
|------------|-------------|
| `dashboard/` | Dashboard desarrollado con Streamlit para la visualización en tiempo real. |
| `docs/` | Documentación técnica del proyecto. |
| `schemas/` | Esquemas Avro utilizados por los productores y consumidores. |
| `scripts/` | Scripts auxiliares para la configuración del entorno. |
| `spark/` | Imagen Docker y aplicaciones de Spark Structured Streaming. |
| `data/` | Persistencia local de archivos Parquet y checkpoints de Spark. |

---
# 7. Puesta en marcha

## Requisitos

- Docker
- Docker Compose
- Git

## Clonar el repositorio

```bash
git clone https://github.com/USUARIO/kappa-digital-twin.git
cd kappa-digital-twin
```

## Configurar las variables de entorno

Crear un archivo `.env` a partir del ejemplo incluido:

```bash
cp .env.example .env
```

Modificar las variables necesarias según el entorno.

## Levantar los servicios

```bash
docker compose up -d
```

Comprobar que todos los contenedores están en ejecución:

```bash
docker compose ps
```

## Crear los topics de Kafka

Si fuese necesario, ejecutar:

```bash
./scripts/create-topics.sh
```

## Acceso a los servicios

| Servicio | Dirección |
|----------|-----------|
| Streamlit | http://localhost:8501 |
| Apache NiFi | http://localhost:8080 |
| MongoDB | localhost:27017 |

> **Nota:** Los puertos pueden variar en función de la configuración definida en `docker-compose.yml`.

---
# 8. Verificación del funcionamiento

Una vez desplegado el entorno, es recomendable verificar que todos los componentes del pipeline están funcionando correctamente.

## Estado de los contenedores

Comprobar que todos los servicios se encuentran en ejecución:

```bash
docker compose ps
```

Se deben encontrar activos, al menos, los siguientes servicios:

- Apache Kafka (KRaft)
- Apache NiFi
- Apache Spark
- MongoDB
- Streamlit
- Fake Digital Twin

## Flujo de datos

La verificación del pipeline se basa en las siguientes comprobaciones:

- Apache NiFi obtiene datos desde la API Open-Meteo y publica eventos en Kafka.
- El Fake Digital Twin genera eventos continuamente.
- Apache Kafka recibe ambos flujos de datos.
- Spark Structured Streaming consume los topics y procesa los eventos.
- Los datos son almacenados en MongoDB y Apache Parquet.
- Streamlit muestra la información en tiempo real.

---
# 9. Evidencias del funcionamiento

Las siguientes capturas muestran el funcionamiento del pipeline de extremo a extremo.

---

## Arquitectura del sistema

La siguiente imagen resume la arquitectura implementada en el proyecto.

![Arquitectura](docs/images/arquitectura.png)

---

## Apache NiFi

NiFi realiza la ingesta de los datos meteorológicos desde Open-Meteo, transforma los mensajes desde JSON a Avro y los publica en Apache Kafka.

### Flujo principal

![NiFi](docs/images/nifi-main.png)

### Flujo de Open-Meteo

![OpenMeteo](docs/images/nifi-openmeteo.png)

---

## Apache Kafka

Los eventos meteorológicos y del gemelo digital son publicados en Kafka para su posterior procesamiento.

![Kafka](docs/images/kafka-publish.png)

---

## Spark Structured Streaming

Spark consume simultáneamente los topics `weather-events` y `turbine-events`, procesa los eventos en microbatches y realiza una doble persistencia en MongoDB y Apache Parquet.

![Spark](docs/images/spark-streaming.png)

---

## MongoDB

Los eventos procesados son almacenados en distintas colecciones para facilitar su consulta.

### Colecciones

![Mongo Collections](docs/images/mongodb-collections.png)

### Eventos meteorológicos

![Weather Events](docs/images/mongodb-weather-events.png)

### Eventos del gemelo digital

![Turbine Events](docs/images/mongodb-turbine-events.png)

---

## Streamlit Dashboard

El dashboard desarrollado con Streamlit permite visualizar el comportamiento del sistema en tiempo real.

### Vista general

![Dashboard](docs/images/streamlit-dashboard.png)

### Métricas

![Dashboard Metrics](docs/images/streamlit-metrics.png)

### Tabla de eventos

![Dashboard Table](docs/images/streamlit-table.png)

---
# 10. Documentación adicional

Para mantener el README centrado en la visión general del proyecto, la documentación técnica detallada se encuentra organizada en la carpeta `docs/`.

| Documento | Descripción |
|-----------|-------------|
| `docs/arquitectura.md` | Descripción detallada de la arquitectura Kappa implementada, componentes y flujo de datos. |
| `docs/modelo-datos.md` | Definición de los esquemas Avro, estructura de los eventos y modelo de datos utilizado. |
| `docs/PLAN.md` | Planificación del proyecto, fases de desarrollo y seguimiento de las tareas realizadas. |

---

# 11. Posibles mejoras

Aunque el proyecto cumple los objetivos planteados, la arquitectura puede evolucionar incorporando nuevas funcionalidades propias de entornos de producción.

Entre las posibles mejoras destacan:

- Incorporar un **Schema Registry** para la gestión centralizada de los esquemas Avro.
- Incorporar métricas, alertas operativas y monitorización centralizada de los servicios.
- Desplegar los servicios sobre **Kubernetes** para mejorar la escalabilidad.
- Incorporar mecanismos de autenticación y autorización para Kafka y MongoDB.
- Implementar pruebas automatizadas para los productores y consumidores.
- Desplegar el proyecto en un entorno cloud utilizando servicios gestionados.

Estas mejoras permitirían evolucionar el proyecto desde un entorno académico hacia una solución más próxima a un escenario empresarial.

---

# 12. Autora

**Andrea Gutierrez**

Proyecto desarrollado como parte de la formación en **Big Data**, aplicando tecnologías de procesamiento de datos en tiempo real y arquitecturas modernas de streaming.

El objetivo del proyecto ha sido diseñar e implementar un pipeline completo de datos siguiendo una arquitectura Kappa, integrando procesos de ingesta, mensajería, procesamiento, almacenamiento y visualización en tiempo real.

---
