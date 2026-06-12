# Fathom Phase 2 processor. Mirrors producer/Dockerfile: slim Python, proto
# bindings generated at build time (.proto is the source of truth).
FROM python:3.12-slim

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY proto/ proto/
RUN python -m grpc_tools.protoc -I proto --python_out=proto --pyi_out=proto \
        proto/marketdata.proto
COPY processor/ processor/

# Container talks to services over the compose network (internal listeners).
ENV KAFKA_BOOTSTRAP=redpanda:9092 \
    SCHEMA_REGISTRY_URL=http://redpanda:8081 \
    PGHOST=timescaledb \
    CH_HOST=clickhouse \
    METRICS_PORT=8003

EXPOSE 8003
CMD ["python", "-m", "processor.consumer"]
