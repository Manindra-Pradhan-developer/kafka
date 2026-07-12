# 🏛 Architecture — Real-Time, Zero-Lag Order Pipeline

> Complements [`README.md`](README.md), [`PRESENTATION.md`](PRESENTATION.md) and
> [`INTERVIEW_GUIDE.md`](INTERVIEW_GUIDE.md). This document explains **why** the
> pipeline is shaped the way it is, and **how** it achieves high throughput
> with near-zero consumer lag.

---

## 1. Component overview

```mermaid
flowchart TB
  subgraph Client
    REST[/REST clients/]
  end

  subgraph SpringBoot[Spring Boot Application]
    CTRL[OrderController]
    PROD[OrderProducer<br/><i>idempotent, async</i>]
    TXPROD[TransactionalOrderPublisher<br/><i>EOS across topics</i>]
    OCON[OrderConsumer<br/><i>manual ack · 3 threads</i>]
    BCON[OrderBatchConsumer<br/><i>bulk polls</i>]
    RCON[NonBlockingRetryConsumer<br/><i>@RetryableTopic</i>]
    DLTCON[DltConsumer]
    STREAMS[Kafka Streams Topology<br/><i>EOS v2</i>]
    IQ[RevenueQueryService<br/><i>interactive queries</i>]
  end

  subgraph Kafka[Kafka Cluster - KRaft]
    T_ORD[[orders.v1<br/>6 partitions]]
    T_PAY[[payments.v1<br/>6 partitions]]
    T_ENR[[orders.enriched.v1]]
    T_REV[[analytics.revenue-by-region.v1<br/>compacted]]
    T_FRD[[analytics.fraud-alerts.v1]]
    T_DLT[[orders.v1.DLT]]
    T_RETRY[[orders.enriched-retry-N<br/>auto-created]]
  end

  REST --> CTRL
  CTRL --> PROD --> T_ORD
  CTRL --> TXPROD --> T_ORD
  TXPROD --> T_PAY
  T_ORD --> OCON
  T_ORD --> BCON
  T_ORD --> STREAMS
  T_PAY --> STREAMS
  STREAMS --> T_ENR
  STREAMS --> T_REV
  STREAMS --> T_FRD
  STREAMS --- IQ
  T_ENR --> RCON
  RCON -. fail .-> T_RETRY
  T_RETRY -. exhausted .-> T_DLT
  OCON -. retry exhausted .-> T_DLT
  T_DLT --> DLTCON
  IQ --> REST
```

---

## 2. Topic design & rationale

| Topic                             | Partitions | Cleanup   | Retention | Why                                          |
|-----------------------------------|-----------:|-----------|-----------|----------------------------------------------|
| `orders.v1`                       | 6          | delete    | 7 days    | Ordering per `orderId`; 6 = target parallelism |
| `payments.v1`                     | 6          | delete    | 7 days    | Co-partitioned with orders for the join      |
| `orders.enriched.v1`              | 6          | delete    | 7 days    | Same partition count for downstream fan-out  |
| `analytics.revenue-by-region.v1`  | 6          | **compact** | ∞ (compacted) | Latest snapshot per region → dashboards        |
| `analytics.fraud-alerts.v1`       | 3          | delete    | 7 days    | Lower volume; alerts pipeline                |
| `orders.v1.DLT`                   | 2          | delete    | 30 days   | Long retention for triage / replay           |

**Partition count = 6** was chosen so the target consumer concurrency
(3 threads × up to 2 instances) can fully parallelise. Adding partitions
later requires re-partitioning if strict key-ordering matters — plan for peak.

---

## 3. End-to-end message flow (happy path)

```mermaid
sequenceDiagram
    autonumber
    participant Client
    participant Ctrl as OrderController
    participant Prod as OrderProducer
    participant Broker as Kafka broker
    participant Con as OrderConsumer
    participant Str as Streams Topology
    Client->>Ctrl: POST /orders
    Ctrl->>Prod: publish(order)
    Prod->>Broker: send(record) + headers
    Broker-->>Prod: ack (leader + ISR)
    Prod-->>Ctrl: CompletableFuture&lt;SendResult&gt;
    Broker->>Con: poll() → record
    Con->>Con: process()
    Con->>Broker: commit offset (MANUAL_IMMEDIATE)
    Broker->>Str: streams.poll() → record
    Str->>Str: filter · join · aggregate
    Str->>Broker: write enriched / revenue / fraud
```

---

## 4. Failure paths

### 4.1 Poison-pill (bad JSON)

```mermaid
sequenceDiagram
    Broker->>Con: bad JSON bytes
    Con->>Con: ErrorHandlingDeserializer
    Con->>DefaultErrorHandler: DeserializationException
    DefaultErrorHandler->>DLT: publish immediately (non-retryable)
```

### 4.2 Transient business error

```mermaid
sequenceDiagram
    Broker->>Con: record
    Con->>Downstream: call()
    Downstream--xCon: 503
    Con->>DefaultErrorHandler: retry #1 (500ms)
    Con->>Downstream: call()
    Downstream--xCon: 503
    Con->>DefaultErrorHandler: retry #2 (1s)
    Con->>Downstream: call() ✓
    Con->>Broker: commit offset
```

### 4.3 Non-blocking retry (`@RetryableTopic`)

```mermaid
sequenceDiagram
    Broker->>RCon: enriched record
    RCon--xRCon: RuntimeException
    RCon->>Broker: forward → orders.enriched-retry-0 (delay 1s)
    Broker->>RCon: retry-0 record after delay
    RCon--xRCon: RuntimeException
    RCon->>Broker: forward → orders.enriched-retry-1 (delay 2s)
    Note over Broker: original partition keeps flowing → **zero lag**
```

---

## 5. Streams topology

```mermaid
flowchart LR
    O[[orders.v1]]:::topic --> F1[filter valid]
    P[[payments.v1]]:::topic --> J
    F1 --> J{stream-stream join<br/>window 30s + grace 10s}
    J --> ENR[[orders.enriched.v1]]:::topic
    ENR --> S[split fraud vs clean]
    S -- fraud --> FRD[[analytics.fraud-alerts.v1]]:::topic
    F1 --> RK[re-key by region]
    RK --> AGG{groupByKey<br/>tumbling 1min<br/>aggregate revenue}
    AGG -- Materialized --> STORE[(revenue-by-region-store<br/>RocksDB)]
    STORE --> IQ[Interactive Query API]
    AGG --> REV[[analytics.revenue-by-region.v1]]:::topic
    classDef topic fill:#0b3d91,color:#fff,stroke:#0b3d91;
```

**Concurrency in Streams** = `min(input-partitions, num.stream.threads)`.
With 6 partitions and `num.stream.threads=3`, each thread owns 2 tasks.

---

## 6. Zero-lag recipe

Zero lag is a **system property**, not a single setting. It falls out of
seven decisions working together:

| # | Decision                                              | File / config                                                                                                                                     |
|---|-------------------------------------------------------|----------------------------------------------------------------------------------------------------------------------------------------------------|
| 1 | Enough partitions for peak parallelism (6)            | [`KafkaTopicConfig`](src/main/java/com/kafka/mastery/config/KafkaTopicConfig.java)                                                                 |
| 2 | Cooperative sticky assignor — incremental rebalance   | [`application.yml`](src/main/resources/application.yml) — `partition.assignment.strategy`                                                          |
| 3 | Manual ack — no offset drift, predictable back-pressure | [`OrderConsumer`](src/main/java/com/kafka/mastery/consumer/OrderConsumer.java)                                                                     |
| 4 | Non-blocking retries via `@RetryableTopic`            | [`NonBlockingRetryConsumer`](src/main/java/com/kafka/mastery/consumer/NonBlockingRetryConsumer.java)                                                |
| 5 | Batch consumer for bulk-friendly workloads            | [`OrderBatchConsumer`](src/main/java/com/kafka/mastery/consumer/OrderBatchConsumer.java)                                                            |
| 6 | Idempotent producer + sticky partitioner + LZ4        | [`application.yml`](src/main/resources/application.yml) producer block                                                                             |
| 7 | Prometheus alert on `kafka_consumer_records_lag_max`  | [`docker-compose.yml`](docker-compose.yml) + [`monitoring/prometheus.yml`](monitoring/prometheus.yml)                                              |

---

## 7. Scaling roadmap

| Load               | What to change                                                     |
|--------------------|--------------------------------------------------------------------|
| < 10 k msg/s       | Single instance, defaults from this repo.                          |
| 10 k – 100 k msg/s | Increase partitions to 12–24, run 2–3 app instances.               |
| 100 k – 1 M msg/s  | Cluster of 3–5 brokers, 24–48 partitions, dedicated Streams pods.   |
| > 1 M msg/s        | Sharded topic families, tiered storage (Kafka 3.6+), MSK/Confluent Cloud. |

---

## 8. What's intentionally *not* in this repo

Kept out to keep the reference tight; each is a great follow-up talk:

- **Schema Registry + Avro/Protobuf** — production-grade schema evolution.
- **SSL/SASL** authentication — wire once, forget forever.
- **Kafka Connect** — CDC via Debezium, JDBC sinks.
- **ksqlDB** — declarative SQL on Kafka streams.
- **Tiered storage** for infinite retention on object stores.
- **Cluster linking** / **MirrorMaker 2** for multi-region DR.

---

## 9. References

- [Kafka docs](https://kafka.apache.org/documentation/)
- [Spring for Apache Kafka reference](https://docs.spring.io/spring-kafka/docs/current/reference/html/)
- Confluent blog — Cooperative rebalance, `@RetryableTopic`, EOS v2
