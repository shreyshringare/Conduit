# Conduit + MerchantRisk

> A distributed message broker and payment fraud engine built from scratch in Java 21 — custom binary TCP protocol, memory-mapped log storage, virtual thread per connection, token bucket rate limiter in a single packed `AtomicLong`.

| **57,169 msg/s** produce (1 KiB, with ACK) | **0.147 ms** p50 · **0.411 ms** p99 fetch | **92 tests** passing | **Java 21** — no Kafka, Netty or Spring in the broker |
|---|---|---|---|

<sub>JMH 1.37, JDK 21, localhost — raw output in [`benchmarks/results.txt`](benchmarks/results.txt).</sub>

Most portfolio projects call a library and call it done. Conduit is the thing *underneath* the library — every layer you'd normally get for free from Kafka or RabbitMQ, hand-rolled to understand exactly how it works.

```mermaid
flowchart LR
    P["ConduitProducer<br/>batching · retry + jitter"] -->|"binary TCP frame<br/>[len][type][corrId][payload]"| B
    subgraph B["Broker — one virtual thread per connection"]
        direction TB
        D["FrameDecoder → sealed BrokerMessage<br/>exhaustive switch"] --> R["Token bucket<br/>one packed AtomicLong, CAS"]
        R --> L["PartitionLog<br/>MappedByteBuffer segments<br/>sparse offset index"]
    end
    L -->|"ProduceResponse(offset)"| P
    C["ConduitConsumer<br/>consumer group · heartbeats"] -->|FetchRequest| B
    B --> O[("RocksDB<br/>committed offsets")]
    M["MerchantRisk engine<br/>YAML rules → ALLOW / FLAG / BLOCK"] -->|"publishes decisions"| B
```

---

## Quick demo

```bash
git clone https://github.com/shreyshringare/Conduit
cd Conduit
make up       # docker compose up --build -d + waits for health
make demo     # runs 3 curl commands, pretty-prints results
make down     # tear down
```

Or without Docker:

**MerchantRisk REST API** (Spring Boot on :8090):

```bash
mvn spring-boot:run -pl merchantrisk-spring
```

```bash
# FLAG: high-value international transaction
curl -s -X POST http://localhost:8090/v1/evaluate \
  -H "Content-Type: application/json" \
  -d '{"merchantId":"m1","deviceId":"d1","amount":75000,"cardCountry":"US","hourOfDay":14,"merchantAgeDays":60,"cardBin":"411111","isInternational":false}' | jq .
# {"type":"FLAG","merchantId":"m1","reason":"High value international transaction","ruleId":"high_value_international","evaluationMs":6}

# BLOCK: new merchant + large transaction
curl -s -X POST http://localhost:8090/v1/evaluate \
  -H "Content-Type: application/json" \
  -d '{"merchantId":"new-m","deviceId":"d1","amount":15000,"cardCountry":"IN","hourOfDay":14,"merchantAgeDays":10,"cardBin":"411111","isInternational":false}' | jq .
# {"type":"BLOCK","merchantId":"new-m","reason":"New merchant attempting large transaction","ruleId":"new_merchant_large_txn","evaluationMs":5}

# ALLOW: low-value domestic
curl -s -X POST http://localhost:8090/v1/evaluate \
  -H "Content-Type: application/json" \
  -d '{"merchantId":"safe-m","deviceId":"d1","amount":500,"cardCountry":"IN","hourOfDay":14,"merchantAgeDays":90,"cardBin":"411111","isInternational":false}' | jq .
# {"type":"ALLOW","merchantId":"safe-m","evaluationMs":2}
```

**Conduit broker** (TCP on :9092):

```bash
java --enable-preview \
  -cp conduit-core/target/conduit-core-1.0-SNAPSHOT.jar \
  dev.conduit.Main --node-id broker-1 --port 9092 --metrics-port 8080
```

```java
// Producer
var producer = new ConduitProducer(ProducerConfig.defaults("localhost", 9092));
Future<Long> offset = producer.send("payments", 0, "hello".getBytes());
System.out.println("Written at offset: " + offset.get()); // 0

// Consumer — lazy join, heartbeats every 3s on a virtual thread
var consumer = new ConduitConsumer(new ConsumerConfig(
    "localhost", 9092, "payments", "group-1", OffsetReset.EARLIEST, 1000));
List<ConsumerRecord> records = consumer.poll();
System.out.println(new String(records.get(0).payload())); // "hello"
consumer.commitOffset();
```

**JMH benchmarks:**

```bash
mvn clean package -pl conduit-bench -DskipTests
java --enable-preview -jar conduit-bench/target/benchmarks.jar -wi 3 -i 5 -f 1
# Results in benchmarks/results.txt
```

**Prometheus metrics:**

```bash
curl http://localhost:8080/metrics
# messages_produced_total, messages_fetched_total, rate_limited_requests_total, active_connections
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────────────┐
│  conduit-client                                                 │
│  ConduitProducer (batching, retry, jitter)                      │
│  ConduitConsumer (lazy join, heartbeat virtual thread)          │
└─────────────────────┬───────────────────────────────────────────┘
                      │  binary TCP  [4B len][2B type][4B corrId][N bytes]
┌─────────────────────▼───────────────────────────────────────────┐
│  conduit-core — Broker                                          │
│                                                                 │
│  ServerSocketChannel                                            │
│    └─ Executors.newVirtualThreadPerTaskExecutor()               │
│         └─ BrokerConnectionHandler (one per connection)         │
│              └─ FrameDecoder.decodeRequest()                    │
│                   └─ switch(BrokerMessage) { // exhaustive      │
│                        case ProduceRequest p  →                 │
│                          TokenBucketRateLimiter.tryAcquire()    │
│                          PartitionLog.append()                  │
│                        case FetchRequest f    →                 │
│                          PartitionLog.readAt()                  │
│                        case JoinGroupRequest  → ...             │
│                        case HeartbeatRequest  → ...             │
│                        case OffsetCommitRequest → RocksDB.put() │
│                        case OffsetFetchRequest  → RocksDB.get() │
│                        case LeaveGroupRequest   → ...           │
│                        case TopicCreateRequest  → ...           │
│                      }                                          │
└──────────────────────────────────┬──────────────────────────────┘
                                   │
              ┌────────────────────┼─────────────────────┐
              │                    │                      │
     ┌────────▼────────┐  ┌────────▼──────┐  ┌───────────▼──────┐
     │  PartitionLog   │  │  TopicManager │  │  OffsetStore     │
     │  multi-segment  │  │  createTopic  │  │  RocksDB         │
     │  roll on full   │  │  listTopics   │  │  group/topic/    │
     └────────┬────────┘  └───────────────┘  │  partition → off │
              │                              └──────────────────┘
     ┌────────▼──────────────────┐
     │  SegmentFile              │
     │  FileChannel + MappedByteBuffer
     │  append(): write loop     │
     │  readAt(): index → mmap   │
     └────────┬──────────────────┘
              │
     ┌────────▼──────────────────┐
     │  SparseOffsetIndex        │
     │  TreeMap<Long,Long>       │
     │  1 entry per 1000 msgs    │
     │  floorKey → scan ≤ 1000  │
     └───────────────────────────┘
```

**Write path (produce):**

```
[4B len][2B PRODUCE][4B corrId][topic][partition][payload]
  → FrameDecoder.decodeRequest()                 // DataInputStream.readFully()
  → switch(message) { case ProduceRequest p ->   // sealed, zero instanceof
  → TokenBucketRateLimiter.tryAcquire()          // CAS packed AtomicLong
  → PartitionLog.append(payload)
      → SegmentFile.append(offset, payload)
          → ByteBuffer.putLong(offset)
          → ByteBuffer.putInt(len)
          → ByteBuffer.put(payload)
          → FileChannel.write() loop until drained
          → SparseOffsetIndex.maybeAppend() if offset % 1000 == 0
  → FrameEncoder.encode(ProduceResponse(offset))  // back to wire
```

---

## Why this is hard to build

Six decisions that aren't obvious until you've hit the problem:

| Problem | Decision | Why |
|---------|----------|-----|
| Rate limiter correctness | Pack tokens + timestamp in **one** `AtomicLong` | Two separate atomics have a TOCTOU window: thread A reads 5 tokens, thread B reads the same state, both refill, both write 15 — the bucket now holds 15 not 5. One CAS covers both. |
| Dispatch extensibility | `sealed interface BrokerMessage` + exhaustive `switch` | Adding a 9th message type without updating the dispatcher is a **compile error**, not a silent runtime miss. `default` is absent — the compiler proves coverage. |
| I/O throughput | `FileChannel.map()` not `FileOutputStream` | `FileOutputStream.write()` copies bytes: user space → kernel buffer → disk. `MappedByteBuffer` eliminates the user-space copy — reads serve bytes directly from the OS page cache. |
| Protocol read correctness | `DataInputStream.readFully()` | TCP is a stream, not a message protocol. A single `read()` call can return fewer bytes than requested. `readFully()` blocks until exactly N bytes arrive. |
| Retry storm | Exponential backoff with **full jitter** | Pure exponential synchronizes retries: all failed producers retry at the same intervals, spiking load exactly when the broker is recovering. Jitter spreads them. |
| Recursive SCC stack overflow | **Iterative Tarjan** with work-stack Frame | Tarjan's DFS reaches O(V) call depth. With 10,000 merchants, each frame ~64 bytes = 640KB of call stack. Java's default is 512KB → stack overflow. Iterative Frame pattern puts the stack on the heap. |
| Concurrency without coordination | Virtual thread per connection | A 200-thread pool serving 10,000 producers means each thread cycles through 50 connections, adding scheduling latency. Virtual threads yield on I/O — 10,000 simultaneous blocking reads with as many OS threads as CPUs. |

---

## Benchmark results

Measured on JDK 21.0.12, Windows 11, localhost. JMH 1.37, 3 warmup + 5 measurement iterations, 16 concurrent producers.

### Produce throughput

| Payload | Throughput | Notes |
|---------|-----------|-------|
| 100 B | 28,594 msg/s | end-to-end with ACK |
| 1 KiB | **57,169 msg/s** | end-to-end with ACK |

### Fetch latency (4 concurrent consumers, 10K preloaded messages)

| p50 | p90 | p99 | p99.9 |
|-----|-----|-----|-------|
| **0.147 ms** | 0.234 ms | 0.411 ms | 5.136 ms |

p50 = 147 µs: full FetchRequest round-trip including sparse index lookup, `MappedByteBuffer` read, and TCP response encoding.

Real JMH output committed in [`benchmarks/results.txt`](benchmarks/results.txt).

---

## Phase status

| Phase | Scope | Tests | Status |
|-------|-------|-------|--------|
| C1 | Protocol layer — sealed `BrokerMessage`, `FrameDecoder`, `FrameEncoder` | 31 | ✓ |
| C2 | `SegmentFile` — `FileChannel` + `MappedByteBuffer` append-only log | 7 | ✓ |
| C3 | `PartitionLog` — multi-segment roll, `SparseOffsetIndex`, `LogRetentionManager` | 6 | ✓ |
| C4 | `TokenBucketRateLimiter` — packed `AtomicLong`, CAS loop | 5 | ✓ |
| C5 | `Broker` — virtual thread accept loop, `StructuredTaskScope`, `BrokerConnectionHandler` | 3 | ✓ |
| C6 | Client SDK — `ConduitProducer` (batching, jitter retry), `ConduitConsumer` (heartbeat) | 3 | ✓ |
| C7 | JMH benchmarks — produce throughput (1KiB: 57K msg/s), fetch latency (p50: 147µs) | — | ✓ |
| M1 | `RuleCondition` sealed hierarchy, exhaustive `RuleEvaluator` | 9 | ✓ |
| M2 | YAML DSL rule loader (SnakeYAML → `RiskRule` list, hot reload) | 7 | ✓ |
| M3 | `SlidingWindowVelocityChecker` — CAS circular buffer, lock-free | 5 | ✓ |
| M4 | `MerchantCircuitBreaker` — `AtomicReference<CircuitState>`, exactly-one-trip guarantee | 5 | ✓ |
| M5 | `MerchantRiskEngine` — wires M1–M4, p999 < 200ms SLA verified | 6 | ✓ |
| M6 | `RiskEventPublisher` — async fire-and-forget to `merchant.risk.decisions`, DLQ on failure | — | ✓ |
| M7 | Spring Boot REST — `POST /v1/evaluate` → `RiskDecision` JSON, curl-tested | — | ✓ |
| M8 | `docker compose up` — 3-node broker + Prometheus + Grafana + Makefile | — | ✓ |
| RW | RingWatch — `IncrementalGraph` + iterative Tarjan SCC, 8 correctness tests | 8 | ✓ |

**Total: 92 tests. All passing.**

---

## Java 21 features used

Every feature is used where it gives a concrete benefit, not for novelty.

| Feature | Location | What it enforces |
|---------|----------|-----------------|
| Virtual threads | `Broker.java` — `newVirtualThreadPerTaskExecutor()` | One thread per connection at 10,000-connection scale without a thread pool |
| Sealed interface | `BrokerMessage.java` — 8 permitted types | Exhaustive dispatch is compiler-verified, not convention |
| Exhaustive switch | `BrokerConnectionHandler.java` | `default` clause absent — compiler rejects any unhandled message type |
| Records | All wire types — `ProduceRequest`, `FetchResponse`, … | Compact constructor validates invariants at construction; `equals`/`hashCode` free |
| `StructuredTaskScope` | `Broker.java` lifecycle | Guarantees no thread outlives the broker; `stop()` + `join()` is the contract |
| Packed `AtomicLong` | `TokenBucketRateLimiter.java` | Single CAS covers token count + timestamp — eliminates TOCTOU between two atomics |
| `FileChannel` + `MappedByteBuffer` | `SegmentFile.java` | OS page cache is the buffer; no user-space copy on reads |

---

## What you can build on top

| Use case | How |
|----------|-----|
| **Payment risk API** | `POST /v1/evaluate` with `TransactionRequest` → `RiskDecision` (ALLOW/FLAG/BLOCK) in < 200ms — works today via `mvn spring-boot:run` |
| Event-driven microservices | Route events between services over `ConduitProducer`/`ConduitConsumer` — same consumer group semantics as Kafka |
| Fraud ring detection | `RingWatch` subscribes to transactions, runs iterative Tarjan SCC over a sliding window — detected rings published to `fraud.alerts` |
| Observability pipeline | Produce structured log events to a topic; consumers index to Elasticsearch, Prometheus, or S3 |
| Dynamic rules without redeploy | `RuleLoader.reload()` picks up a modified `merchantrisk-rules.yml` at runtime — no restart needed |
| Multi-model A/B testing | Shard traffic by partition — consumer group A reads partition 0, group B reads partition 1 |

---

## Dev setup

```bash
# Build everything
mvn clean package -DskipTests

# Run tests (conduit-core — 49 tests)
mvn test -pl conduit-core

# Run integration tests (conduit-client — starts a real broker)
mvn test -pl conduit-client

# Run benchmarks
mvn clean package -pl conduit-bench -DskipTests
java --enable-preview -jar conduit-bench/target/benchmarks.jar \
  -wi 3 -i 5 -f 1 -rf text -rff benchmarks/results.txt

# Start broker
java --enable-preview \
  -cp conduit-core/target/conduit-core-1.0-SNAPSHOT.jar \
  dev.conduit.Main --node-id broker-1 --port 9092 --metrics-port 8080
```

---

## Wire protocol

Every TCP frame (client → broker):

```
[4 bytes: payload_length   big-endian int ]
[2 bytes: message_type     big-endian short]  ← from MessageTypes constants
[4 bytes: correlation_id   big-endian int ]
[N bytes: payload                         ]
```

Every response (broker → client):

```
[4 bytes: correlation_id   big-endian int ]
[2 bytes: response_type    big-endian short]
[N bytes: response payload                ]
```

`ProduceRequest` payload:

```
[2 bytes: topic_len]
[topic_len: topic UTF-8]
[4 bytes: partition]
[1 byte:  requires_ack   0x01=true]
[4 bytes: message_len]
[message_len: payload bytes]
```

`FetchRequest` payload:

```
[2 bytes: topic_len]
[topic_len: topic UTF-8]
[4 bytes: partition]
[8 bytes: offset   big-endian long]
[4 bytes: max_bytes]
```

---

## Config

| Variable / arg | Default | Description |
|----------------|---------|-------------|
| `--node-id` | required | Broker identity (used in logs and future cluster coordination) |
| `--port` | required | TCP listener port |
| `--metrics-port` | `0` (disabled) | Prometheus HTTP metrics port |
| `BrokerConfig.logDir` | required | Root directory for segment files |
| `BrokerConfig.maxSegmentBytes` | `64 MiB` | Roll to new segment when current exceeds this |
| `RateLimitConfig.produceCapacity` | `1000` | Token bucket capacity for ProduceRequests per connection |
| `RateLimitConfig.fetchCapacity` | `500` | Token bucket capacity for FetchRequests per connection |
| `ProducerConfig.lingerMs` | `5` | Max time to wait before flushing a batch |
| `ProducerConfig.batchSizeBytes` | `65536` | Max batch size before forced flush |
| `ConsumerConfig.pollTimeoutMs` | `1000` | Max time poll() blocks waiting for messages |

---

## On-disk format

Segment file (`{logDir}/{topic}-{partition}/{baseOffset:020d}.log`):

```
[8 bytes: offset          big-endian long, monotonically increasing]
[4 bytes: payload_length  big-endian int]
[N bytes: payload]
```

Sparse index (`{baseOffset:020d}.index`, one entry per 1000 messages):

```
[8 bytes: message offset]
[8 bytes: byte position in .log file]
```

Example: `data/merchant.transactions-0/00000000000000000000.log`

---

## Tech stack

| Layer | Technology |
|-------|-----------|
| Language | Java 21 — virtual threads, sealed interfaces, records, pattern matching |
| I/O | `java.nio.channels.FileChannel` + `MappedByteBuffer` |
| Concurrency | `java.util.concurrent.atomic`, `StructuredTaskScope` (preview) |
| Offset store | RocksDB via `rocksdbjni:8.3.2` |
| Metrics | Prometheus `simpleclient` + HTTP server |
| Rule config | SnakeYAML (merchantrisk-core) |
| REST API | Spring Boot 3.2 (merchantrisk-spring, planned M7) |
| Build | Maven multi-module |
| Tests | JUnit 5 + AssertJ + Testcontainers |
| Benchmarks | JMH 1.37 |
