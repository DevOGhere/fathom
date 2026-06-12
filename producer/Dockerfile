# Fathom Phase 1 producer. Slim Python; proto bindings are generated at build
# time (the .proto is the source of truth, *_pb2.py is gitignored).
FROM python:3.12-slim

WORKDIR /app

# librdkafka ships inside the confluent-kafka wheel — no apt build deps needed.
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

# Schema source + codegen, then app code.
COPY proto/ proto/
RUN python -m grpc_tools.protoc -I proto --python_out=proto --pyi_out=proto \
        proto/marketdata.proto
COPY producer/ producer/

# Container talks to services over the compose network (internal listeners).
ENV KAFKA_BOOTSTRAP=redpanda:9092 \
    SCHEMA_REGISTRY_URL=http://redpanda:8081 \
    METRICS_PORT=8002

EXPOSE 8002
CMD ["python", "-m", "producer.producer"]
