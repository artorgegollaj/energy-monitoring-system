# Image of the meter simulator (task A2).
# Build context is the repo root (see docker-compose.yml), because the image needs data/meters.csv.
FROM python:3.11.18-slim-trixie

# No .pyc files; logs go straight to stdout so `docker logs` shows them immediately.
ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    METERS_FILE=/app/data/meters.csv

# The simulator never needs root.
RUN useradd --create-home --uid 10001 simulator

WORKDIR /app

# Dependencies before the code, so this layer stays cached when only the code changes.
COPY simulator/requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY data/meters.csv data/meters.csv
COPY simulator/generator.py simulator/errors.py simulator/producer.py ./

USER simulator

CMD ["python", "producer.py"]
