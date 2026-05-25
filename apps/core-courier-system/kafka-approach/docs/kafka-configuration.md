# Kafka Configuration Analysis — Core Courier System

## 1. Producer Configuration

| Setting | first-mile | mid-mile | last-mile |
|---------|-----------|----------|-----------|
| Type | `SyncProducer` | `SyncProducer` | `SyncProducer` |
| RequiredAcks | `WaitForAll` (all ISR) | `WaitForAll` | `WaitForAll` |
| Return.Successes | `true` | `true` | `true` |
| Retry.Max | `3` | default (`3`) | default (`3`) |
| Partitioning | By key (`package_id`) | By key (`package_id`) | By key (`package_id`) |
| Batching | None | None | None |
| Compression | None | None | None |

All three services use `SyncProducer` — each message is sent one at a time and blocks until the broker acknowledges. No batching or compression is configured.

---

## 2. Consumer Configuration

| Setting | mid-mile | last-mile |
|---------|----------|-----------|
| Consumer Group | `mid-mile-group` | `last-mile-group` |
| Subscribes to | `package.picked_up` | `package.in_transit` |
| Offsets.Initial | `OffsetOldest` | `OffsetOldest` |
| Rebalance Strategy | `RoundRobin` | `RoundRobin` |
| Commit | Manual (`MarkMessage`) | Manual (`MarkMessage`) |
| Fetch batching | Not configured (Sarama defaults) | Not configured (Sarama defaults) |

Sarama defaults applied (not explicitly set):

| Setting | Default Value |
|---------|--------------|
| `Consumer.Fetch.Min` | 1 byte |
| `Consumer.Fetch.Max` | 0 (unlimited) |
| `Consumer.MaxWaitTime` | 250ms |
| `Consumer.MaxProcessingTime` | 100ms |

---

## 3. Topic Configuration

Created by `kafka-init` service at startup:

| Topic | Partitions | Replication Factor | Retention | Max Size/Partition |
|-------|-----------|-------------------|-----------|-------------------|
| `package.picked_up` | 3 | 1 | Not set (default: 7 days) | Not set (default: unlimited) |
| `package.in_transit` | 10 | 1 | Not set (default: 7 days) | Not set (default: unlimited) |
| `package.delivered` | 10 | 1 | Not set (default: 7 days) | Not set (default: unlimited) |
| `package.delivery_failed` | 3 | 1 | Not set (default: 7 days) | Not set (default: unlimited) |

---

## 4. Broker-Level Settings

Single-node KRaft broker (no ZooKeeper):

| Setting | Value | Meaning |
|---------|-------|---------|
| Mode | KRaft (single broker + controller) | No high availability |
| `KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR` | 1 | Internal offsets topic — single copy |
| `KAFKA_TRANSACTION_STATE_LOG_REPLICATION_FACTOR` | 1 | Transaction log — single copy |
| `KAFKA_TRANSACTION_STATE_LOG_MIN_ISR` | 1 | Min in-sync replicas for txn log |
| `KAFKA_AUTO_CREATE_TOPICS_ENABLE` | true | Topics auto-created if not pre-existing |
| `log.retention.hours` | Not set (default: 168h / 7 days) | How long messages are retained |
| `log.retention.bytes` | Not set (default: -1 / unlimited) | Max bytes per partition before deletion |
| `log.segment.bytes` | Not set (default: 1GB) | Size of each log segment file |

---

## 5. Message Flow

```
POST /pickup
    → first-mile (producer)
        → topic: package.picked_up [3 partitions]
            → mid-mile-group (consumer, 3 replicas)
                → mid-mile (producer)
                    → topic: package.in_transit [10 partitions]
                        → last-mile-group (consumer, 10 replicas)
                            → topic: package.delivered [10 partitions]
                            → topic: package.delivery_failed [3 partitions]
```

---

## 6. Gaps — Current vs Production Recommendation

| Area | Current State | Production Recommendation |
|------|--------------|--------------------------|
| Batching | None (sync, one-at-a-time) | Use `AsyncProducer` with `Flush.Messages=100`, `Flush.Frequency=10ms` |
| Compression | None | `Snappy` or `LZ4` for throughput; `Zstd` for best compression ratio |
| Replication | RF=1 on all topics | RF=3 minimum for durability |
| Retention time | Kafka default (7 days) | Set explicitly per topic based on replay/audit needs |
| Retention size | Unlimited | Set `log.retention.bytes` per partition to cap disk usage |
| Min ISR | Not set on topics | `min.insync.replicas=2` with RF=3 |
| Consumer fetch | Sarama defaults | Tune `Fetch.Min`/`MaxWaitTime` for throughput vs latency tradeoff |
| Idempotence | Not enabled | Enable `Idempotent=true` for exactly-once producer semantics |
| Dead Letter Queue | Manual publish to `package.delivery_failed` | Formalize DLQ with retry policies and alerting |
| Monitoring | kafka-exporter for Prometheus | Add consumer lag alerting thresholds |

---

## 7. Notes

- `OffsetOldest` on consumers ensures no messages are lost on restart (at-least-once delivery)
- Messages are keyed by `package_id` — guarantees ordering per package within a partition
- Linked spans (not parent-child) across Kafka boundaries — each service starts its own trace
- `correlation_id` (trace ID from first-mile) enables cross-trace querying in Tempo
- Current setup is optimized for dev/demo: correctness over throughput, simplicity over resilience
