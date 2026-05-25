# Port Mapping — Simultaneous Deployment

Both the Kafka and RabbitMQ approaches can run simultaneously on a single node. Each stack is fully isolated with its own database, message broker, and observability pipeline.

## Port Map

| Service | Kafka Approach | RabbitMQ Approach |
|---------|---------------|-------------------|
| first-mile API | :8081 | :8082 |
| Web UI | :3001 | :3002 |
| Locust (load test) | :8089 | :8090 |
| PostgreSQL | :5432 | :5433 |
| Broker | :9092 (Kafka) | :5672 (AMQP) |
| Broker UI | :8080 (kafka-ui) | :15672 (RabbitMQ Management) |
| OTel Collector (gRPC) | :4317 | :4327 |
| OTel Collector (HTTP) | :4318 | :4328 |
| OTel Collector (metrics) | :8888 | :8889 |
| Tempo (traces) | :3200 | :3201 |
| Prometheus (metrics) | :9090 | :9091 |
| Loki (logs) | :3100 | :3101 |
| Grafana (dashboards) | :3000 | :3003 |
| Kafka Exporter | :9308 | — |

## Running Both Stacks

```bash
# Terminal 1 — Kafka approach
cd apps/core-courier-system/kafka-approach
docker compose up --build

# Terminal 2 — RabbitMQ approach
cd apps/core-courier-system/rabbitmq-approach
docker compose up --build
```

## Filtering Containers by Approach

Each container is labeled with `approach=kafka` or `approach=rabbitmq`.

```bash
# List containers by approach
docker ps --filter "label=approach=kafka"
docker ps --filter "label=approach=rabbitmq"

# Stats for a specific approach
docker stats $(docker ps -q --filter "label=approach=kafka")
docker stats $(docker ps -q --filter "label=approach=rabbitmq")

# Logs for a specific approach
docker ps -q --filter "label=approach=rabbitmq" | xargs -I {} docker logs {}
```

## Stopping

```bash
# Stop kafka approach
cd apps/core-courier-system/kafka-approach
docker compose down

# Stop rabbitmq approach
cd apps/core-courier-system/rabbitmq-approach
docker compose down

# Remove persistent volumes
docker compose down -v
```
