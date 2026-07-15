# Plan de trabajo

## Fase 1 — Diseño y documentación

- [x] Definir arquitectura Kappa.
- [x] Definir las fuentes de datos.
- [x] Diseñar los esquemas Avro.
- [x] Documentar el modelo de datos.
- [x] Crear la estructura inicial del repositorio.

## Fase 2 — Infraestructura

- [x] Configurar Apache Kafka en modo KRaft.
- [x] Crear los topics de Kafka.
- [x] Corregir y validar el healthcheck de Kafka.
- [x] Levantar MongoDB.
- [ ] Levantar Apache NiFi.
- [ ] Añadir Apache Spark oficial.

## Fase 3 — Gemelo digital

- [ ] Crear simulador del aerogenerador.
- [ ] Relacionar viento, potencia, RPM y vibración.
- [ ] Dockerizar el simulador.
- [ ] Enviar eventos a NiFi.

## Fase 4 — Open-Meteo

- [ ] Consultar la API desde NiFi.
- [ ] Seleccionar los campos meteorológicos.
- [ ] Normalizar los datos.
- [ ] Publicar eventos en Kafka.

## Fase 5 — Apache NiFi

- [ ] Crear flujo meteorológico.
- [ ] Crear flujo del gemelo digital.
- [ ] Convertir los registros a Avro.
- [ ] Publicar en los topics correspondientes.
- [ ] Exportar y documentar el flujo.

## Fase 6 — Spark Structured Streaming

- [ ] Consumir eventos Avro desde Kafka.
- [ ] Deserializar los mensajes.
- [ ] Aplicar validaciones.
- [ ] Correlacionar meteorología y aerogenerador.
- [ ] Generar alertas.

## Fase 7 — Persistencia

- [ ] Guardar histórico en Parquet.
- [ ] Guardar resultados operativos en MongoDB.
- [ ] Validar checkpoints.
- [ ] Comprobar recuperación del pipeline.

## Fase 8 — Presentación

- [ ] Crear dashboard.
- [ ] Añadir capturas.
- [ ] Completar README.
- [ ] Crear diagrama final.
- [ ] Publicar el repositorio en GitHub.
