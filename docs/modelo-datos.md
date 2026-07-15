# Modelo de datos

El pipeline utiliza dos flujos independientes de eventos.

## Topic `weather-events`

Contiene datos meteorológicos obtenidos desde Open-Meteo.

Campos principales:

- `location_id`
- `event_time`
- `temperature_c`
- `relative_humidity_pct`
- `wind_speed_kmh`
- `wind_direction_deg`
- `weather_code`

## Topic `turbine-events`

Contiene eventos generados por el gemelo digital simulado.

Campos principales:

- `turbine_id`
- `location_id`
- `event_time`
- `rotor_rpm`
- `power_kw`
- `nacelle_temperature_c`
- `vibration_mm_s`
- `blade_pitch_deg`
- `operating_status`

## Correlación

Spark Structured Streaming relacionará ambos flujos mediante:

- `location_id`
- ventanas temporales

## Alertas

Se generarán las siguientes alertas:

- `HIGH_WIND`
- `HIGH_VIBRATION`
- `HIGH_TEMPERATURE`
- `CRITICAL_TURBINE_RISK`
