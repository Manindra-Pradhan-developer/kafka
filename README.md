# 🚀 Kafka Mastery — Real-Time Order Processing Pipeline

> A **production-grade Spring Boot + Apache Kafka reference project** that
> demonstrates *every* important Kafka concept in a single runnable
> codebase — built specifically for **interview preparation** and a
> **team presentation** on high-throughput / zero-lag real-time systems.

---

## 🎯 What this project proves

Given a domain of **e-commerce order processing** (Orders + Payments →
Enriched Orders + Fraud Alerts + Windowed Revenue Analytics), this
codebase exercises every major Kafka feature:

| Category                | Feature                                                      | Where |
|-------------------------|--------------------------------------------------------------|-------|
| **Producer**            | Idempotent, `acks=all`, LZ4 compression, sticky batching     | [`application.yml`](src/main/resources/application.yml), [`OrderProducer`](src/main/java/com/kafka/mastery/producer/OrderProducer.java) |
|                         | Async send with `CompletableFuture` callback                 | [`OrderProducer`](src/main/java/com/kafka/mastery/producer/OrderProducer.java) |
|                         | Custom **RegionPartitioner** for locality routing            | [`RegionPartitioner`](src/main/java/com/kafka/mastery/producer/partitioner/RegionPartitioner.java) |
|                         | **Transactions / exactly-once** across topics                | [`TransactionalOrderPublisher`](src/main/java/com/kafka/mastery/producer/TransactionalOrderPublisher.java), [`TransactionalProducerConfig`](src/main/java/com/kafka/mastery/config/TransactionalProducerConfig.java) |
|                         | Message headers (correlation-id, region, source)             | [`OrderProducer`](src/main/java/com/kafka/mastery/producer/OrderProducer.java) |
| **Consumer**            | Manual acknowledgment (`MANUAL_IMMEDIATE`)                   | [`OrderConsumer`](src/main/java/com/kafka/mastery/consumer/OrderConsumer.java) |
|                         | `concurrency = 3` — multi-threaded per-instance              | [`OrderConsumer`](src/main/java/com/kafka/mastery/consumer/OrderConsumer.java) |
|                         | **Batch consumer** — bulk processing                         | [`OrderBatchConsumer`](src/main/java/com/kafka/mastery/consumer/OrderBatchConsumer.java) |
|                         | **CooperativeStickyAssignor** — incremental rebalance        | [`application.yml`](src/main/resources/application.yml) |
|                         | Rebalance listener hooks                                     | [`RebalanceListenerRegistrar`](src/main/java/com/kafka/mastery/consumer/RebalanceListenerRegistrar.java) |
|                         | `read_committed` isolation                                   | [`application.yml`](src/main/resources/application.yml) |
| **Reliability**         | `ErrorHandlingDeserializer` — poison-pill protection         | [`KafkaConsumerConfig`](src/main/java/com/kafka/mastery/config/KafkaConsumerConfig.java) |
|                         | Exponential retry + **Dead Letter Topic** publish            | [`KafkaConsumerConfig`](src/main/java/com/kafka/mastery/config/KafkaConsumerConfig.java) |
|                         | **Non-blocking retries** via `@RetryableTopic`               | [`NonBlockingRetryConsumer`](src/main/java/com/kafka/mastery/consumer/NonBlockingRetryConsumer.java) |
|                         | DLT observer                                                 | [`DltConsumer`](src/main/java/com/kafka/mastery/consumer/DltConsumer.java) |
| **Topic design**        | Programmatic creation, compaction, retention                 | [`KafkaTopicConfig`](src/main/java/com/kafka/mastery/config/KafkaTopicConfig.java) |
| **Kafka Streams**       | Stateless: `filter`, `mapValues`, `split/branch`             | [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java) |
|                         | Stateful: `groupByKey`, `aggregate`                          | [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java) |
|                         | **Windowing** (Tumbling 1 min, grace 15 s)                   | [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java) |
|                         | **Stream–stream join** in 30-s window                        | [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java) |
|                         | Materialized state store + **Interactive Queries**           | [`RevenueQueryService`](src/main/java/com/kafka/mastery/streams/RevenueQueryService.java) |
|                         | `processing.guarantee = exactly_once_v2`                     | [`application.yml`](src/main/resources/application.yml) |
| **Observability**       | Micrometer → Prometheus metrics + Actuator                   | [`application.yml`](src/main/resources/application.yml), Grafana |
| **Testing**             | Embedded Kafka integration test                              | [`KafkaMasteryIntegrationTest`](src/test/java/com/kafka/mastery/KafkaMasteryIntegrationTest.java) |

---

## 🏃 Quick start

### 0. Requirements

- **JDK 17+**
- **Docker Desktop** (for Kafka broker)
- **Maven 3.9+**

### 1. Start Kafka + Kafka UI + Prometheus + Grafana

```powershell
docker compose up -d
```

- Kafka UI  → http://localhost:8080
- Prometheus → http://localhost:9090
- Grafana   → http://localhost:3000 (admin/admin)

### 2. Run the Spring Boot app

```powershell
mvn spring-boot:run
```

App starts on **http://localhost:8090** and auto-creates all topics on first run.

### 3. Drive the demo

```powershell
# single order
curl -X POST http://localhost:8090/orders

# atomic order + payment (Kafka transaction — exactly-once)
curl -X POST http://localhost:8090/orders/tx

# 10 000-message throughput burst on 8 threads
curl -X POST "http://localhost:8090/orders/bulk?count=10000&threads=8"

# interactive query — real-time revenue from the Streams state store
curl http://localhost:8090/revenue/US
curl http://localhost:8090/revenue/EU

# processed count
curl http://localhost:8090/stats
```

Open **Kafka UI** (http://localhost:8080) and browse:
- `orders.v1`, `payments.v1`, `orders.enriched.v1`
- `analytics.revenue-by-region.v1` (compacted — one entry per region)
- `analytics.fraud-alerts.v1`
- `orders.v1.DLT` (dead-letter — should stay empty unless you feed bad data)

### 4. Run the integration test

```powershell
mvn test
```

Uses `@EmbeddedKafka` — no Docker required for tests.

---

## 📚 Companion reading

| Doc                                              | Purpose                                                              |
|--------------------------------------------------|----------------------------------------------------------------------|
| [`INTERVIEW_GUIDE.md`](INTERVIEW_GUIDE.md)       | 100+ interview Q&A, from junior to staff level                        |
| [`PRESENTATION.md`](PRESENTATION.md)             | Team deck — talking points, slide-by-slide                            |
| [`ARCHITECTURE.md`](ARCHITECTURE.md)             | Diagrams, tuning rationale, "how zero-lag is achieved"                |

---

## 🧪 Suggested demo flow (for the team presentation)

1. `docker compose up -d` — walk through **KRaft mode** (no Zookeeper).
2. `mvn spring-boot:run` — highlight topic auto-creation in the logs.
3. `POST /orders` → open Kafka UI → show partitioning by key.
4. `POST /orders/tx` → highlight **atomic** publish of order + payment.
5. `POST /orders/bulk?count=50000` → watch Grafana / Kafka UI dashboards; show
   throughput (~50 k msg/s on a laptop) and **consumer lag returning to 0**.
6. `GET /revenue/US` → live windowed revenue served from an in-process state store
   with **sub-millisecond latency** — no database involved.
7. Kill the app, restart → note **CooperativeSticky** incremental rebalance in logs.

---

## 🗂 Project layout

```
src/main/java/com/kafka/mastery/
├── KafkaMasteryApplication.java
├── config/                          ← topic, producer, consumer, streams config
├── model/                           ← OrderEvent, PaymentEvent, EnrichedOrder, RevenueSnapshot
├── producer/                        ← async & transactional producers, custom partitioner
├── consumer/                        ← single, batch, DLT, non-blocking retry, rebalance
├── streams/                         ← topology + interactive queries
└── controller/                      ← REST facade to drive every scenario
```
