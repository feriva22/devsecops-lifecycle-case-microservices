# RabbitMQ Configuration Analysis — Core Courier System

## 1. Publisher Configuration

| Setting | first-mile | mid-mile | last-mile |
|---------|-----------|----------|-----------|
| Channel | Shared single channel | Shared single channel | Shared single channel |
| Exchange | `courier.events` (topic) | `courier.events` (topic) | `courier.events` (topic) |
| Delivery Mode | Persistent (2) | Persistent (2) | Persistent (2) |
| Mandatory | false | false | false |
| Routing Key | `package.picked_up` | `package.in_transit` | `package.delivered`, `package.delivery_failed` |
| Message ID | `package_id` | `package_id` | `package_id` |
| Content Type | `application/json` | `application/json` | `application/json` |
| Confirm Mode | Not enabled | Not enabled | Not enabled |
| Batching | None (publish per message) | None (publish per message) | None (publish per message) |
| Compression | None | None | None |

All three services publish one message at a time using `PublishWithContext`. Messages are marked persistent (written to disk by RabbitMQ).

---

## 2. Consumer Configuration

| Setting | mid-mile | last-mile |
|---------|----------|-----------|
| Queue | `mid-mile-queue` | `last-mile-queue` |
| Routing Key Binding | `package.picked_up` | `package.in_transit` |
| Consumer Tag | `mid-mile-consumer` | `last-mile-consumer` |
| Auto-Ack | false (manual ack) | false (manual ack) |
| Prefetch Count (QoS) | 10 | 5 |
| Exclusive | false | false |
| Dead Letter Exchange | `courier.dlx` | `courier.dlx` |
| Dead Letter Routing Key | `mid-mile.failed` | `last-mile.failed` |

---

## 3. Exchange and Queue Topology

### Exchanges

| Exchange | Type | Durable | Purpose |
|----------|------|---------|---------|
| `courier.events` | topic | yes | Main event exchange for all courier events |
| `courier.dlx` | topic | yes | Dead letter exchange for failed messages |

### Queues

| Queue | Durable | Routing Key | Consumer | DLX Routing Key |
|-------|---------|-------------|----------|-----------------|
| `mid-mile-queue` | yes | `package.picked_up` | mid-mile | `mid-mile.failed` |
| `last-mile-queue` | yes | `package.in_transit` | last-mile | `last-mile.failed` |
| `delivered-queue` | yes | `package.delivered` | (downstream) | — |
| `delivery-failed-queue` | yes | `package.delivery_failed` | (downstream) | — |

---

## 4. Message Flow

```
POST /pickup
    → first-mile (publisher)
        → exchange: courier.events [routing_key: package.picked_up]
            → mid-mile-queue (prefetch=10, 3 competing consumers)
                → mid-mile (publisher)
                    → exchange: courier.events [routing_key: package.in_transit]
                        → last-mile-queue (prefetch=5, 10 competing consumers)
                            → exchange: courier.events [routing_key: package.delivered]
                                → delivered-queue
                            → exchange: courier.events [routing_key: package.delivery_failed]
                                → delivery-failed-queue
```

---

## 5. Broker Settings

Single-node RabbitMQ 3.13 with management and prometheus plugins:

| Setting | Value | Meaning |
|---------|-------|---------|
| Image | `rabbitmq:3.13-management-alpine` | Includes management UI + Prometheus |
| User | `courier` | Default application user |
| VHost | `/` | Default virtual host |
| Prometheus metrics | Port 15692 | Per-object metrics enabled |
| Management UI | Port 15672 | Web-based admin interface |
| AMQP | Port 5672 | Client connections |

### Enabled Plugins

- `rabbitmq_management` — Web UI, HTTP API, metrics
- `rabbitmq_prometheus` — Native Prometheus endpoint at :15692

---

## 6. Acknowledgment and Retry Behavior

| Scenario | Action | Result |
|----------|--------|--------|
| Message processed successfully | `Ack(false)` | Message removed from queue |
| Processing error (non-retryable) | `Nack(false, false)` | Message sent to DLX |
| Processing error (retryable) | `Nack(false, true)` | Message requeued for retry |
| Consumer crash | Automatic requeue | RabbitMQ redelivers to another consumer |

---

## 7. Trace Context Propagation

- W3C `traceparent` and `tracestate` headers injected into AMQP message headers
- Custom `amqpCarrier` adapter wraps `amqp.Table` for OTel `TextMapPropagator`
- Consumer extracts headers and creates linked spans (not parent-child)
- `correlation_id` field in payload enables cross-trace querying in Tempo

---

## 8. Gaps — Current vs Production Recommendation

| Area | Current State | Production Recommendation |
|------|--------------|--------------------------|
| Publisher confirms | Not enabled | Enable confirm mode for guaranteed delivery |
| Connection pooling | Single connection + channel per service | Use connection pool with multiple channels |
| HA / Quorum queues | Classic queues | Use quorum queues for durability across nodes |
| Clustering | Single node | 3-node cluster minimum |
| Message TTL | Not set | Set per-queue TTL to prevent unbounded growth |
| Queue max length | Not set | Set `x-max-length` to cap memory usage |
| Prefetch tuning | 10 (mid-mile), 5 (last-mile) | Tune based on processing time and throughput |
| DLX consumers | No consumer on DLX queues | Add alerting/retry service consuming from DLX |
| TLS | Not enabled | Enable TLS for AMQP connections in production |
| Shovel/Federation | Not configured | Use for cross-DC replication if needed |
| Lazy queues | Not enabled | Enable for high-volume queues to reduce memory |
| Priority queues | Not used | Consider `x-max-priority` for express packages |

---

## 9. Comparison with Kafka Approach

| Aspect | Kafka | RabbitMQ |
|--------|-------|----------|
| Message retention | 7 days (log-based) | Until consumed (queue-based) |
| Replay capability | Native (offset reset) | Not native (requires DLX or plugin) |
| Ordering | Per-partition guarantee | Per-queue (single consumer) |
| Parallelism model | Partitions + consumer groups | Competing consumers on queue |
| Backpressure | Consumer pulls at own pace | Prefetch count limits in-flight |
| Routing flexibility | Topic name only | Exchange types + routing keys + bindings |
| Dead letter handling | Manual publish to DLQ topic | Native DLX with automatic routing |
| Message acknowledgment | Offset commit (batch) | Per-message ack/nack |
| Broker scaling | Add partitions | Add nodes to cluster |

---

## 10. How to Run

```bash
cd apps/core-courier-system/rabbitmq-approach
docker compose up --build
```

### Ports

| Port | Service |
|------|---------|
| 3003 | Grafana |
| 3002 | Web UI |
| 5672 | RabbitMQ (AMQP) |
| 8082 | first-mile API |
| 8090 | Locust |
| 9091 | Prometheus |
| 15672 | RabbitMQ Management UI |
| 15692 | RabbitMQ Prometheus metrics |
| 5433 | PostgreSQL |
