# 📖 Kafka Interview Preparation Guide

> A structured, 100-question walkthrough covering everything from Kafka
> fundamentals to advanced system-design questions typically asked in
> **backend / distributed-systems / data-engineering** interviews.
> Each answer includes a **✅ what to say**, and where relevant a
> **🔎 deep dive** link back to code in this repo.

---

## 📚 Table of contents

1. [Fundamentals](#1-fundamentals)
2. [Producers](#2-producers)
3. [Consumers & Consumer Groups](#3-consumers--consumer-groups)
4. [Delivery semantics & Transactions](#4-delivery-semantics--transactions)
5. [Storage, Log, Retention, Compaction](#5-storage-log-retention-compaction)
6. [Replication, ISR, Leader Election](#6-replication-isr-leader-election)
7. [Kafka Streams](#7-kafka-streams)
8. [Schema management (Avro / Registry)](#8-schema-management-avro--registry)
9. [Performance & Tuning](#9-performance--tuning)
10. [Reliability, DLT, Retries](#10-reliability-dlt-retries)
11. [Security](#11-security)
12. [Monitoring](#12-monitoring)
13. [Kafka vs alternatives](#13-kafka-vs-alternatives)
14. [System-design scenarios](#14-system-design-scenarios)

---

## 1. Fundamentals

**Q1. What is Apache Kafka?**
✅ A **distributed, partitioned, replicated commit log** with a
publish–subscribe interface. Producers append to topic partitions,
consumers read at their own pace tracking a per-partition **offset**.
Kafka is designed for high-throughput streaming (millions of msg/s per
cluster) with durable, ordered storage.

**Q2. Core concepts — Topic, Partition, Offset, Broker.**
- **Topic** — logical stream name.
- **Partition** — ordered, immutable log; the *unit of parallelism* and *ordering*.
- **Offset** — monotonically increasing id inside a partition.
- **Broker** — a Kafka server; a cluster is a set of brokers.

**Q3. Why is Kafka so fast?**
Sequential disk I/O (append-only log), **zero-copy** via `sendfile()`,
page cache reuse, batching + compression, and offloading fan-out to
consumers (they *pull* — the broker doesn't push).

**Q4. Difference between a queue and Kafka?**
A queue deletes a message after it's consumed. Kafka is a **log**:
messages persist based on **retention** and can be re-read by any number of
consumer groups. Multiple independent consumers read the same data.

**Q5. What is a consumer group?**
A named set of consumers sharing the load of a topic. Each partition is
consumed by **exactly one** consumer in the group at a time. Different
groups can read the same topic independently.

**Q6. What is KRaft mode?**
Kafka's built-in Raft consensus replacing Zookeeper (default from 3.5+).
Same brokers act as controllers → simpler ops, faster failover, fewer moving parts.
→ used in this repo's [`docker-compose.yml`](docker-compose.yml).

**Q7. Difference between a Kafka broker and a Kafka controller?**
Broker = data node (stores/serves partitions).
Controller = the elected broker that manages metadata (partition
leadership, ISR changes). In KRaft, controllers form a Raft quorum.

**Q8. What ordering guarantees does Kafka provide?**
Order is guaranteed **only within a single partition**. To keep messages
for one entity in order → use the entity's id as the message **key**.
→ code: [`OrderProducer#publish`](src/main/java/com/kafka/mastery/producer/OrderProducer.java) uses `orderId` as key.

---

## 2. Producers

**Q9. How does a producer decide which partition to write to?**
1. If a partition is specified → use it.
2. Else if a key is present → `hash(key) % numPartitions` (with the
   default partitioner) or **sticky partitioner** batching (default in
   modern clients when key is null).
3. Else round-robin / sticky.

**Q10. What is the sticky partitioner?**
Default since Kafka 2.4. When key is null it sticks to a partition until
a batch is full, dramatically improving batching / throughput.

**Q11. What are `acks=0`, `acks=1`, `acks=all`?**
- `0` — fire-and-forget, may lose data.
- `1` — leader ack only, may lose data on leader failover.
- `all` — leader + all in-sync replicas → **durable**; combined with
  `min.insync.replicas ≥ 2` → true fault tolerance.

**Q12. What is producer idempotence?**
`enable.idempotence=true`. The broker de-duplicates retried messages
using a `(producer-id, sequence-number)` pair per partition → no
duplicates on transient failures. Requires `acks=all`, `retries > 0`,
`max.in.flight.requests.per.connection ≤ 5`.

**Q13. Batching parameters?**
- `linger.ms` — max wait to fill a batch (higher = better throughput, worse latency).
- `batch.size` — bytes per batch (default 16 KB; 32–128 KB is common).
- `buffer.memory` — total producer memory pool.
- `compression.type` — `lz4` / `snappy` for speed, `zstd` for ratio.

**Q14. Custom partitioner — when?**
Data locality (all records for region X on the same partitions), key
skew mitigation, tenancy isolation. → see
[`RegionPartitioner`](src/main/java/com/kafka/mastery/producer/partitioner/RegionPartitioner.java).

**Q15. Sync vs async send?**
Sync = block on `future.get()` → simple, low throughput.
Async = attach a callback → high throughput; use for at-least-once with
retries handled by the client.

**Q16. What happens on producer retry?**
Broker validates the sequence number against last committed for that
producer → duplicates get rejected (with idempotence). Without
idempotence, retries can create duplicates.

---

## 3. Consumers & Consumer Groups

**Q17. How is work assigned across a consumer group?**
The **group coordinator** (a broker) runs a partition assignment
strategy across the group members: **Range**, **RoundRobin**,
**Sticky**, or **CooperativeSticky**.

**Q18. What is `CooperativeStickyAssignor`?**
Incremental cooperative rebalance protocol: instead of revoking ALL
partitions from every consumer (stop-the-world), only the affected
partitions move. Massively reduces lag spikes during scaling events.
→ configured in [`application.yml`](src/main/resources/application.yml).

**Q19. What triggers a rebalance?**
- Consumer joins/leaves.
- Consumer misses heartbeats (`session.timeout.ms`).
- Consumer misses `poll()` deadline (`max.poll.interval.ms`).
- Topic metadata change (partition count).

**Q20. Auto-commit vs manual-commit?**
`enable.auto.commit=true` commits every `auto.commit.interval.ms` — risk
of losing OR duplicating work at boundaries. **Manual commit** after
successful processing is the reliable choice (at-least-once).
→ [`OrderConsumer`](src/main/java/com/kafka/mastery/consumer/OrderConsumer.java) uses
`MANUAL_IMMEDIATE`.

**Q21. Difference between `commitSync` and `commitAsync`?**
Sync retries automatically and blocks — safer.
Async is non-blocking, no retries — combine both: `commitAsync` during
normal loop, `commitSync` on shutdown/close.

**Q22. What is `max.poll.records`?**
Max records returned per `poll()` call. Higher → more parallel work per
poll, but more risk of hitting `max.poll.interval.ms`. Tune with
processing latency in mind.

**Q23. What is `max.poll.interval.ms`?**
The upper bound on the time between two consecutive `poll()` calls
before the group coordinator considers the consumer dead and rebalances.

**Q24. What is `fetch.min.bytes` and `fetch.max.wait.ms`?**
Broker won't respond until it has ≥ `fetch.min.bytes` OR `fetch.max.wait.ms`
elapses — trades latency for throughput.

**Q25. How do you consume in parallel?**
- Add partitions.
- Increase `concurrency` (Spring) or run more consumer instances.
- Consumers > partitions → some are idle.

**Q26. What is consumer lag?**
`log-end-offset – committed-offset` per partition. Key SLO metric. See
`kafka-consumer-groups.sh --describe --group ...` or JMX / Prometheus.

**Q27. What is a heartbeat?**
Consumer sends heartbeats every `heartbeat.interval.ms` to the group
coordinator. If missed for `session.timeout.ms` → rebalance.

**Q28. How to pause/resume consumption? (backpressure)**
`Consumer#pause(partitions)` / `resume(...)`. In Spring, use
`MessageListenerContainer#pause()`. Great for slow downstream systems.

---

## 4. Delivery semantics & Transactions

**Q29. Three delivery semantics.**
- **At-most-once** — auto-commit before processing → possible loss.
- **At-least-once** — process, then commit → possible duplicates → idempotent handlers.
- **Exactly-once** — Kafka transactions + `read_committed` consumers, or idempotent handlers.

**Q30. What is `exactly-once` in Kafka? (EOS)**
Producer transactions atomically commit a set of writes across partitions
AND their consumer offsets. Consumers with `isolation.level=read_committed`
skip aborted records. Works within Kafka; not for external side-effects.

**Q31. What is `exactly_once_v2` in Kafka Streams?**
Simpler, more efficient EOS mode (Kafka 3.0+). Single producer per task,
enabled via `processing.guarantee=exactly_once_v2`. → this repo's Streams config.

**Q32. Difference between idempotent producer and transactional producer?**
Idempotent = no duplicates for a **single** partition on retry.
Transactional = **atomic** commit across **multiple** partitions and
topics + offset commit. → see
[`TransactionalOrderPublisher`](src/main/java/com/kafka/mastery/producer/TransactionalOrderPublisher.java).

**Q33. What is `transactional.id`?**
Producer identity that lets the coordinator fence out **zombie** producers
after a crash → single-writer guarantee. Spring appends a suffix per
instance to your prefix ([`TransactionalProducerConfig`](src/main/java/com/kafka/mastery/config/TransactionalProducerConfig.java)).

**Q34. Consumer isolation levels?**
- `read_uncommitted` (default) — sees all records incl. aborted transactional ones.
- `read_committed` — hides aborted; blocks on `LSO` (last stable offset) — small latency cost.

---

## 5. Storage, Log, Retention, Compaction

**Q35. What is a segment file?**
A partition is split into segment files (`.log`, `.index`, `.timeindex`).
Rolls by size (`segment.bytes`) or time (`segment.ms`). Old segments are
retention-eligible.

**Q36. Retention vs compaction?**
- **Retention (delete)** — drop segments older than `retention.ms` or over `retention.bytes`.
- **Compaction (compact)** — keep only the latest value per key.
- **compact,delete** — both.

**Q37. When to use log compaction?**
Materialising a "current state" from a log: user profiles, feature flags,
KTable changelog topics, config snapshots. → this repo's
`analytics.revenue-by-region.v1` is compacted.

**Q38. Tombstones?**
A record with `key=X, value=null` in a compacted topic tells consumers
"X is deleted". Combined with `delete.retention.ms` for eventual removal.

**Q39. How does Kafka guarantee durability?**
- Replicated log (`replication.factor ≥ 3`).
- `acks=all` + `min.insync.replicas=2` → survives one broker loss.
- Data flushed to page cache; fsync tunable but usually left to the OS.

---

## 6. Replication, ISR, Leader Election

**Q40. What is ISR (In-Sync Replica)?**
Replicas that are caught up to the leader within `replica.lag.time.max.ms`.
Only ISR members are eligible to be elected leader.

**Q41. What is `unclean.leader.election.enable`?**
If `true`, out-of-sync replicas can become leaders → potential data loss.
**Best practice: `false`.**

**Q42. What is `min.insync.replicas`?**
Minimum ISR needed for a producer with `acks=all` to succeed.
Combining `RF=3` + `min.insync.replicas=2` + `acks=all` = classic durable setup.

**Q43. How does controller failover work in KRaft?**
Raft-elected leader among controller nodes. Sub-second failover
compared to Zookeeper-based ~30s.

---

## 7. Kafka Streams

**Q44. What is Kafka Streams?**
A **client-side** library for building stream-processing apps directly
on top of Kafka. No separate cluster — parallelism = partition count.
Provides KStream (event stream) and KTable (changelog table) abstractions.

**Q45. KStream vs KTable vs GlobalKTable?**
- `KStream` — every record is an independent event.
- `KTable` — latest value per key; backed by a **changelog** topic.
- `GlobalKTable` — replicated to every instance; enables non-key joins.

**Q46. Stateless vs stateful operations?**
Stateless: `filter`, `map`, `mapValues`, `flatMap`, `branch/split`.
Stateful: `groupByKey`, `count`, `aggregate`, `reduce`, joins → require **state stores**.

**Q47. What is a state store?**
Local KV / window / session store (default: **RocksDB**) that persists
aggregation state on disk with a Kafka-topic **changelog** for recovery.

**Q48. Windowing types?**
- **Tumbling** — fixed size, non-overlapping.
- **Hopping** — fixed size, overlapping (`advanceBy < size`).
- **Sliding** — every incoming record → new window.
- **Session** — dynamic size based on inactivity gap.
→ [`OrderStreamsTopology`](src/main/java/com/kafka/mastery/streams/OrderStreamsTopology.java) uses 1-min tumbling.

**Q49. What is grace period?**
Extra time to accept late-arriving events after a window closes. Trade-off:
correctness vs latency of final results.

**Q50. Join types?**
- **KStream ⨝ KStream** — must be windowed.
- **KStream ⨝ KTable** — enrichment; not windowed.
- **KTable ⨝ KTable** — always up-to-date result table.
- **KStream ⨝ GlobalKTable** — join on any field (not just key).

**Q51. What is co-partitioning?**
For a join, both inputs must have the **same partition count** and be
partitioned by the same key. Otherwise Streams throws
`TopologyException`. Solve with `repartition()` or `selectKey`.

**Q52. Interactive Queries?**
Directly query a Streams state store to serve reads (dashboards, APIs)
without a separate DB. See
[`RevenueQueryService`](src/main/java/com/kafka/mastery/streams/RevenueQueryService.java).

**Q53. Streams DSL vs Processor API?**
DSL = high-level, functional (`.filter().map().groupBy()`).
Processor API = low-level; you write custom `Processor<K,V>` classes,
attach state stores manually — more flexibility.

**Q54. What is `commit.interval.ms` in Streams?**
Frequency of committing offsets & flushing state store caches. Lower =
lower latency but more overhead. `100 ms` under `exactly_once_v2` is common.

---

## 8. Schema management (Avro / Registry)

**Q55. Why a Schema Registry?**
- Enforces schema compatibility (`BACKWARD` / `FORWARD` / `FULL`).
- Stores schemas by id → messages carry only a 4-byte id, huge savings.
- Prevents "poison-pill" deployments.

**Q56. Compatibility modes.**
- `BACKWARD` — new schema can read old data (default in Confluent).
- `FORWARD` — old schema can read new data.
- `FULL` — both.
- `NONE` — no checks (avoid).

**Q57. Avro vs JSON vs Protobuf?**
| | Size | Schema | Speed | Cross-lang |
|-|-|-|-|-|
| JSON | 🔴 large | Optional | 🟡 | ✅ |
| Avro | 🟢 compact | ✅ mandatory | ✅ | ✅ |
| Protobuf | 🟢 | ✅ | ✅ | ✅ |

---

## 9. Performance & Tuning

**Q58. How do you scale throughput?**
- Add partitions (up to hardware limits).
- Larger producer batches (`linger.ms`, `batch.size`).
- Compression (`lz4`).
- Multiple producer / consumer instances.
- Bigger `max.poll.records` on consumers.
- SSD storage on brokers.

**Q59. How do you scale for low latency?**
- Lower `linger.ms` (0–5 ms).
- Lower `fetch.max.wait.ms` (10–100 ms).
- Small `commit.interval.ms` in Streams.
- Enough partitions to avoid queueing.

**Q60. How many partitions do I need?**
Rule of thumb: `partitions ≥ target_throughput_MBps / per_partition_throughput_MBps`
(≈10 MB/s per partition on commodity HW). Balance parallelism against
per-broker file-handle count.

**Q61. What is over-partitioning?**
Too many partitions → more open files, more replication traffic, longer
controller failover, small-file overhead. Aim for hundreds per broker, not thousands.

**Q62. Producer throughput knobs in this repo?**
- `compression.type=lz4`
- `linger.ms=20`
- `batch.size=64 KB`
- `buffer.memory=64 MB`
- `enable.idempotence=true` + `acks=all`
→ [`application.yml`](src/main/resources/application.yml).

**Q63. Consumer throughput knobs in this repo?**
- `max.poll.records=500`
- `fetch.min.bytes=1024`, `fetch.max.wait.ms=100`
- `concurrency=3` per listener + CooperativeSticky assignor
- Manual ack after processing → predictable back-pressure.

---

## 10. Reliability, DLT, Retries

**Q64. What is a poison-pill message?**
A record the consumer can't deserialize (bad JSON, wrong schema). Solve
with `ErrorHandlingDeserializer` → the record goes to the error handler
instead of crashing the consumer. → [`KafkaConsumerConfig`](src/main/java/com/kafka/mastery/config/KafkaConsumerConfig.java).

**Q65. Retry patterns?**
- **Blocking retry** — `DefaultErrorHandler` with backoff — pauses partition.
- **Non-blocking retry** — `@RetryableTopic` — forwards to retry topics
  with delays, original partition keeps flowing.
→ [`NonBlockingRetryConsumer`](src/main/java/com/kafka/mastery/consumer/NonBlockingRetryConsumer.java).

**Q66. Dead Letter Topic (DLT)?**
After max retries, the record is published to a `.DLT` topic with
original headers for triage / replay tooling. → [`DltConsumer`](src/main/java/com/kafka/mastery/consumer/DltConsumer.java).

**Q67. Idempotent consumer design?**
Track processed keys (e.g., `(topic, partition, offset)` in a DB with a
unique constraint) OR make the downstream operation idempotent
(upserts, deduping keys). Essential for at-least-once + effective EOS.

---

## 11. Security

**Q68. Kafka auth options?**
- **SSL/TLS** — encryption + optional client cert auth.
- **SASL/PLAIN**, **SASL/SCRAM-SHA-256/512** — username/password.
- **SASL/GSSAPI** — Kerberos.
- **SASL/OAUTHBEARER** — OIDC / OAuth 2.

**Q69. Authorisation?**
ACLs on topics/groups/transactional-ids via `kafka-acls.sh`, managed by
authorizers (default: `AclAuthorizer`).

**Q70. Common secure config?**
```
security.protocol=SASL_SSL
sasl.mechanism=SCRAM-SHA-512
ssl.truststore.location=/certs/kafka.truststore
```

---

## 12. Monitoring

**Q71. Metrics you must watch.**
- **Consumer lag** per group/partition (SLO).
- Producer error rate, request latency, batch size.
- Broker under-replicated partitions (URP), request queue size.
- `ActiveControllerCount = 1`.
- Log flush latency, network I/O.

**Q72. How does this repo expose metrics?**
Spring Boot Actuator + Micrometer + `/actuator/prometheus`, scraped by
Prometheus, visualised in Grafana → see [`application.yml`](src/main/resources/application.yml) and
[`docker-compose.yml`](docker-compose.yml).

---

## 13. Kafka vs alternatives

| | Kafka | RabbitMQ | Pulsar | Kinesis | SQS |
|-|-|-|-|-|-|
| Model | Log | Queue | Log+Queue | Log | Queue |
| Throughput | ⭐⭐⭐⭐⭐ | ⭐⭐ | ⭐⭐⭐⭐⭐ | ⭐⭐⭐⭐ | ⭐⭐ |
| Replay | ✅ | 🟡 | ✅ | ✅ | ❌ |
| Ordering | Per partition | Per queue | Per partition | Per shard | FIFO limited |
| Ops effort | High → Cloud (MSK/Confluent) | Medium | High | AWS-managed | AWS-managed |

---

## 14. System-design scenarios

### 🎯 Scenario A: Design a high-throughput order-processing pipeline (this repo)

Key talking points:
1. **Topic design** — `orders.v1`, `payments.v1`, `orders.enriched.v1`, DLT, compacted analytics.
2. **Partition strategy** — key by `orderId` for ordering; region prefix for locality.
3. **Producers** — idempotent + `acks=all` + LZ4 + sticky partitioner.
4. **Consumers** — `MANUAL_IMMEDIATE`, `concurrency=3`, `CooperativeStickyAssignor`.
5. **Exactly-once** — transactional publish (`TransactionalOrderPublisher`) + `read_committed`.
6. **Reliability** — `ErrorHandlingDeserializer`, exponential retry, DLT + `@RetryableTopic`.
7. **Real-time analytics** — Kafka Streams: windowed revenue + fraud detection via stream-stream join.
8. **Interactive queries** — dashboards read the Streams state store directly (`RevenueQueryService`).
9. **Observability** — Prometheus lag metrics, Kafka UI, Grafana dashboards.
10. **Zero-lag** — see [`ARCHITECTURE.md`](ARCHITECTURE.md#zero-lag-recipe).

### 🎯 Scenario B: How would you migrate from RabbitMQ → Kafka?

- Map queues → topics; workers → consumer groups.
- Introduce **schemas** (Avro + registry).
- Idempotent consumers (Kafka doesn't ack per-message like AMQP).
- Design partitioning for ordering.
- Dual-write via a bridge during cut-over.

### 🎯 Scenario C: 1 M events / sec — can Kafka handle it?

Yes. Sketch:
- 30–50 brokers, NVMe SSDs, 10 GbE.
- Producer clients using compression + batching.
- 1 000 partitions total (~20-30/broker).
- Multiple consumer groups scaling horizontally.
- Monitoring: URP, request queue, ISR shrink events.

### 🎯 Scenario D: End-to-end exactly-once between Kafka → Postgres.

- Kafka transactions can't span JDBC.
- Solutions:
  - **Transactional outbox** in Postgres → Debezium CDC → Kafka.
  - Idempotent upserts (`INSERT ... ON CONFLICT DO UPDATE`) keyed by `(topic, partition, offset)`.
  - **Kafka Connect** with the JDBC sink + upsert mode.

### 🎯 Scenario E: Preventing consumer lag from ballooning.

- Right-size partitions ≥ peak parallelism required.
- `CooperativeSticky` — no stop-the-world rebalances.
- Non-blocking retries via `@RetryableTopic` (don't stall the partition).
- Auto-scale consumers on lag metric (`kafka.consumer.records-lag-max`).
- Batch processing where possible.
- Backpressure via `pause/resume` on slow downstream.

---

## 🎓 Extra credit — questions candidates often miss

- **Q: Can you shrink a topic's partition count?** → No. You can only add.
- **Q: What breaks when you add partitions to a keyed topic?** → Existing keys re-hash to different partitions → ordering broken for in-flight keys. Plan migrations carefully.
- **Q: What is `LEO`, `HW`, `LSO`?** → Log End Offset (next to append), High Watermark (last replicated), Last Stable Offset (last non-aborted for transactions).
- **Q: What is `tiered storage`?** → Kafka 3.6+ feature — offloads cold segments to S3/HDFS, giving virtually unlimited retention.
- **Q: How to safely rename a topic?** → You can't rename; create the new one, produce/consume dual-write, cut over.
- **Q: Difference between `poll()` returning 0 records and being blocked?** → `poll(timeout)` may return empty when nothing arrived; it's not blocking — you should still call it regularly.

---

Good luck! 🍀
