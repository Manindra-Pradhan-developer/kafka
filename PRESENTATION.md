# 🎤 Team Presentation
## Building a **Highly Scalable, Real-Time, Zero-Lag** Pipeline with Kafka + Spring Boot

> Duration: ~30–40 min · Audience: Engineers · Format: slide-by-slide + live demo
> Repo: this codebase. Each slide references the relevant file(s).

---

## 🎬 Slide 1 · The Goal

Build a **real-time order-processing pipeline** that must:

- Ingest **hundreds of thousands of events per second**
- Deliver end-to-end **sub-second latency**
- Maintain **zero consumer lag** under bursty traffic
- Survive broker / consumer failures **without data loss**
- Serve **live analytics** to dashboards **without a database in the hot path**

> **Kafka is uniquely suited to this problem** — let's see why, and how we
> assembled it into a production-grade Spring Boot application.

---

## 🧭 Slide 2 · Why Kafka?

| Requirement                     | Kafka feature                                         |
|---------------------------------|-------------------------------------------------------|
| Massive throughput              | Append-only log, sequential I/O, zero-copy send       |
| Horizontal scale                | Partitioning + consumer groups                        |
| Durability                      | Replication, `acks=all`, `min.insync.replicas`        |
| Ordering per entity             | Key-based partitioning                                |
| Replay & time travel            | Long retention, offset seeking                        |
| Exactly-once                    | Idempotent producer + transactions                    |
| Real-time analytics             | Kafka Streams — state stores + windowing              |

---

## 🏗️ Slide 3 · Reference Architecture

```mermaid
flowchart LR
  REST[REST API<br/>OrderController] -- publish --> P((Producer))
  P --> T1[[orders.v1<br/>6 partitions]]
  P --> T2[[payments.v1<br/>6 partitions]]
  T1 --> C1[OrderConsumer<br/>manual-ack, 3 threads]
  T1 --> BC[OrderBatchConsumer<br/>batch mode]
  T1 --> S{{Kafka Streams<br/>Topology}}
  T2 --> S
  S -->|join, 30s window| T3[[orders.enriched.v1]]
  S -->|windowed 1-min<br/>aggregate| T4[[analytics.revenue-by-region.v1<br/>COMPACTED]]
  S -->|filter fraud| T5[[analytics.fraud-alerts.v1]]
  C1 -.retry+DLT.-> T6[[orders.v1.DLT]]
  T3 --> RC[NonBlockingRetryConsumer<br/>@RetryableTopic]
  T4 --> IQ[Interactive Queries<br/>state store]
  IQ --> API[REST GET /revenue/US]
```

---

## 🎯 Slide 4 · Domain Model

- `OrderEvent` — key = `orderId` → strict per-order ordering
- `PaymentEvent` — key = `orderId` → **co-partitioned** with orders for the join
- `EnrichedOrder` — join output
- `RevenueSnapshot` — windowed aggregate output (compacted topic)

Files: [`model/`](src/main/java/com/kafka/mastery/model/)

---

## 🚀 Slide 5 · Producer configuration for high throughput + durability

```yaml
producer:
  acks: all
  properties:
    enable.idempotence: true          # no duplicates on retry
    linger.ms: 20                     # batch build-up window
    batch.size: 65536                 # 64 KB batches
    compression.type: lz4             # fast + high ratio
    buffer.memory: 67108864           # 64 MB
    max.in.flight.requests.per.connection: 5
```

> **Why this combo works:** idempotence + `acks=all` gives durability;
> LZ4 + batching gives throughput; sticky partitioner (default in
> modern clients) fills batches efficiently even for keyless records.

Code: [`OrderProducer`](src/main/java/com/kafka/mastery/producer/OrderProducer.java)

---

## 🛒 Slide 6 · Publishing an order — async with callback

```java
CompletableFuture<SendResult<String,Object>> future = kafkaTemplate.send(record);
future.whenComplete((result, ex) -> {
   if (ex != null) log.error("send failed", ex);
   else           log.info("sent to {}-{}@{}", meta.topic(), meta.partition(), meta.offset());
});
```

**Non-blocking** — REST endpoint returns immediately, delivery ack
flows into an async logger / metrics sink.

---

## 🔒 Slide 7 · Exactly-once with Kafka transactions

```java
@Transactional("kafkaTransactionManager")
public void publishOrderWithPayment(OrderEvent o, PaymentEvent p) {
    txKafkaTemplate.send("orders.v1",   o.getOrderId(), o);
    txKafkaTemplate.send("payments.v1", p.getOrderId(), p);
}
```

Both writes are atomic — consumers with `isolation.level=read_committed`
either see both or see neither, even across topics/partitions.

Code: [`TransactionalOrderPublisher`](src/main/java/com/kafka/mastery/producer/TransactionalOrderPublisher.java)

---

## 🎧 Slide 8 · Consumer — manual ack + concurrency

```java
@KafkaListener(topics = "orders.v1",
               concurrency = "3",
               containerFactory = "orderListenerContainerFactory")
public void consume(ConsumerRecord<String, OrderEvent> record, Acknowledgment ack) {
    process(record.value());
    ack.acknowledge();          // commit ONLY after success
}
```

- **Manual ack** → no message lost on crash, no lag drift.
- **Concurrency = 3** → 3 threads per instance × N instances = up to `partitions` total parallelism.
- **CooperativeSticky** → incremental rebalance, no stop-the-world.

Code: [`OrderConsumer`](src/main/java/com/kafka/mastery/consumer/OrderConsumer.java)

---

## 🧯 Slide 9 · Failure handling — Retry + DLT

```java
new DefaultErrorHandler(
    new DeadLetterPublishingRecoverer(kafkaTemplate,
        (rec, ex) -> new TopicPartition("orders.v1.DLT", rec.partition() % 2)),
    exponentialBackoff(500ms → 5s, 4 attempts));
```

- Transient errors → retried with exponential backoff.
- `IllegalArgumentException` → *not* retried, straight to DLT.
- DLT is consumed by [`DltConsumer`](src/main/java/com/kafka/mastery/consumer/DltConsumer.java) for alerting.

Code: [`KafkaConsumerConfig`](src/main/java/com/kafka/mastery/config/KafkaConsumerConfig.java)

---

## 🚦 Slide 10 · Non-blocking retries — keep lag flat

```java
@RetryableTopic(attempts = "4",
                backoff = @Backoff(delay = 1000, multiplier = 2))
@KafkaListener(topics = "orders.enriched.v1")
public void handle(ConsumerRecord<String, OrderEvent> r) { ... }
```

- Auto-creates `-retry-0`, `-retry-1`, ..., `-dlt` topics.
- Failed records are **forwarded**, not blocked → original partition
  keeps flowing → **lag stays at zero**.

Code: [`NonBlockingRetryConsumer`](src/main/java/com/kafka/mastery/consumer/NonBlockingRetryConsumer.java)

---

## 🌊 Slide 11 · Kafka Streams — the real magic

```java
KStream<String, OrderEvent>   orders   = builder.stream("orders.v1");
KStream<String, PaymentEvent> payments = builder.stream("payments.v1");

// 30-second stream-stream join
orders.join(payments, this::merge,
        JoinWindows.ofTimeDifferenceAndGrace(30s, 10s))
      .to("orders.enriched.v1");

// Windowed revenue aggregation (per region, per minute)
orders.selectKey((k,v) -> v.getRegion())
      .groupByKey()
      .windowedBy(TimeWindows.ofSizeAndGrace(1min, 15s))
      .aggregate(::empty, ::accumulate, Materialized.as("revenue-by-region-store"))
      .toStream().to("analytics.revenue-by-region.v1");
```

- No external stream engine (no Flink, no Spark).
- Runs **inside the Spring Boot process**, scales with partitions.
- **`exactly_once_v2`** guarantee.

Code: [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java)

---

## 🔍 Slide 12 · Interactive Queries — DB-less dashboards

```java
ReadOnlyWindowStore<String, RevenueSnapshot> store =
    streams.store(StoreQueryParameters.fromNameAndType(
        "revenue-by-region-store", QueryableStoreTypes.windowStore()));

store.fetch("US", from, to);   // ← sub-millisecond
```

REST endpoint `GET /revenue/US` serves data straight from the in-memory
state store — **no Postgres, no Elasticsearch** in the hot path.

Code: [`RevenueQueryService`](src/main/java/com/kafka/mastery/streams/RevenueQueryService.java)

---

## 📊 Slide 13 · The "Zero-Lag Recipe"

1. **Partitions ≥ target parallelism** — 6 per topic here.
2. **`CooperativeStickyAssignor`** — no stop-the-world rebalances.
3. **Manual ack** — no auto-commit drift.
4. **Non-blocking retries** — `@RetryableTopic` never stalls the partition.
5. **Batch consumers** where downstream is bulk-friendly.
6. **Pre-warmed producers** with big buffer + LZ4 + sticky partitioning.
7. **Streams `commit.interval.ms=100`** + `exactly_once_v2` — low-latency EOS.
8. **Auto-scale on `kafka.consumer.records-lag-max`** metric (Prometheus).

---

## 📈 Slide 14 · Observability

- **Micrometer + Prometheus + Actuator** → `/actuator/prometheus`
- **Kafka UI** → live topic browser, message inspector, consumer-group lag
- **Grafana** → pre-wired dashboards
- **Structured logs** with correlation-id headers

Everything spins up with a single `docker compose up -d`.

---

## 🧪 Slide 15 · Testing strategy

- `spring-kafka-test` **`@EmbeddedKafka`** — full stack, no Docker required.
- `kafka-streams-test-utils` — deterministic topology tests with `TopologyTestDriver`.
- Chaos scenarios: kill broker container mid-load, verify DLT drains.

Test file: [`KafkaMasteryIntegrationTest`](src/test/java/com/kafka/mastery/KafkaMasteryIntegrationTest.java)

---

## 🎬 Slide 16 · LIVE DEMO SCRIPT

1. `docker compose up -d` — open Kafka UI.
2. `mvn spring-boot:run` — show topic auto-creation logs.
3. `POST /orders` × 5 → show partitioning in Kafka UI.
4. `POST /orders/tx` → show both `orders.v1` and `payments.v1` update atomically.
5. `POST /orders/bulk?count=50000&threads=8` → watch throughput & lag → 0.
6. `GET /revenue/US` → real-time windowed answers from Streams.
7. Kill and restart the app → highlight **incremental rebalance** log lines.

---

## 🎁 Slide 17 · Take-away checklist

Steal these defaults for any new Kafka project:

- ✅ `enable.idempotence=true`, `acks=all`, `linger.ms≥10`, `compression=lz4`
- ✅ `ErrorHandlingDeserializer` + `DefaultErrorHandler` with backoff + DLT
- ✅ `MANUAL_IMMEDIATE` ack + `CooperativeStickyAssignor`
- ✅ Kafka Streams for real-time analytics — skip standalone stream engines
- ✅ Prometheus scrape of `kafka.consumer.records-lag-max` — page on it
- ✅ Programmatic topic creation with `NewTopic` beans
- ✅ Schema Registry + Avro/Protobuf for production (add-on beyond this repo)

---

## ❓ Slide 18 · Q & A

Deep-dive material:
- [`INTERVIEW_GUIDE.md`](INTERVIEW_GUIDE.md) — 100+ questions with answers
- [`ARCHITECTURE.md`](ARCHITECTURE.md) — deeper diagrams and rationale
- [`README.md`](README.md) — hands-on runbook

Thanks! 🎉
