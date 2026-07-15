FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .

RUN pip install --no-cache-dir -r requirements.txt

COPY app.py generator.py models.py ./

ENV PYTHONUNBUFFERED=1
ENV EVENT_INTERVAL_SECONDS=5
ENV TURBINE_ID=WT-001
ENV LOCATION_ID=barakaldo-wind-farm
ENV INITIAL_WIND_SPEED_MS=8.0
ENV LOG_LEVEL=INFO

CMD ["python", "app.py"]
