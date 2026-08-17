# Conduit + MerchantRisk

> A distributed message broker and payment fraud detection engine built from scratch in Java 21 — every design decision is defensible line-by-line in a technical interview.

No frameworks for the core work. Custom binary TCP protocol. Memory-mapped append-only log. Virtual thread per connection. Token bucket rate limiter in a single packed `AtomicLong`. This is what Java 21 looks like when you use the language, not wrap it.

---

## Quick Start

```bash
git clone https://github.com/shreyshringare/conduit-platform
cd conduit-platform
mvn clean package -DskipTests
java --enable-preview -jar conduit-bench/target/benchmarks.jar -wi 3 -i 5 -f 1
```

Run the broker standalone:

```bash
java --enable-preview -cp conduit-core/target/conduit-core-1.0-SNAPSHOT.jar \
  dev.conduit.Main --node-id broker-1 --port 9092 --metrics-port 8080
```

---

## Architecture

```
┌─────────────────────────────────────────────────────────────┐
│  conduit-client                                             │
│  ConduitProducer ──────── binary TCP ──────── ConduitConsumer │
└─────────────────────┬───────────────┬───────────────────────┘
                      │               │
┌─────────────────────▼───────────────▼───────────────────────┐
│  conduit-core  Broker (virtual thread per connection)       │
│                                                             │
│  FrameDecoder → exhaustive switch on sealed BrokerMessage   │
│                 ↓                                           │
│  BrokerConnectionHandler ─── rate limit (packed AtomicLong) │
│         ↓                ↓                                  │
│  TopicManager      OffsetStore (RocksDB)                    │
│         ↓                                                   │
│  PartitionLog                                               │
│    ├── SegmentFile (FileChannel + MappedByteBuffer)         │
│    └── SparseOffsetIndex (TreeMap, 1 entry per 1000 msgs)   │
│                                                             │
│  StructuredTaskScope ─ lifecycle management                 │
└─────────────────────────────────────────────────────────────┘
```

**Data flow — produce path:**

```
Client sends [4B len][2B type][4B corrId][N bytes payload]
  → FrameDecoder.decodeRequest()
  → switch(BrokerMessage) { case ProduceRequest p -> ... }   // sealed, exhaustive
  → TokenBucketRateLimiter.tryAcquire()                      // CAS packed AtomicLong
  → PartitionLog.append()
      → SegmentFile.append()
          → FileChannel.write() loop until buffer drained
          → SparseOffsetIndex.maybeAppend() every 1000 msgs
  → FrameEncoder.encodeResponse(ProduceResponse(offset))
```

---

## Benchmark Results

Measured on JDK 21.0.12, Windows 11, localhost. JMH 1.37, 3 warmup + 5 measurement iterations.

### Produce Throughput (16 concurrent producers)

| Payload | Throughput     | Notes                             |
|---------|----------------|-----------------------------------|
| 100 B   | 28,594 msg/s   | end-to-end with ACK               |
| 1 KiB   | **57,169 msg/s** | end-to-end with ACK, gate passes |

Each producer has its own TCP connection. The broker handles each connection in a separate virtual thread. No pipelining — every request waits for its acknowledgment.

### Fetch Latency (4 concurrent consumers)

| Percentile | Latency  |
|-----------|---------|
| p50       | 0.147 ms |
| p90       | 0.234 ms |
| p95       | 0.272 ms |
| p99       | 0.411 ms |
| p99.9     | 5.136 ms |

p50 = 147 µs for a full FetchRequest round-trip: index lookup → `MappedByteBuffer` read → TCP response.

---

## Java 21 Design Decisions

Every Java 21 feature is used where it gives a concrete benefit, not for novelty.

| Feature | Location | Why here, not somewhere else |
|---|---|---|
| **Virtual threads** | `Broker.java` — `Executors.newVirtualThreadPerTaskExecutor()` | One blocking-I/O thread per connection. With 10,000 clients, platform threads need a pool; virtual threads need nothing. |
| **Sealed interface** | `BrokerMessage.java` — 8 permitted types | The compiler proves the `switch` in `BrokerConnectionHandler` is exhaustive. Adding a 9th message type without updating the dispatch is a compile error, not a silent runtime miss. |
| **Exhaustive switch** | `BrokerConnectionHandler.java` — `switch(message) { case ProduceRequest p -> ...}` | Zero `instanceof` chains. Pattern variable extraction in the arm is free. The `default` clause is absent because the sealed set closes the domain. |
| **Records** | All wire types (`ProduceRequest`, `FetchResponse`, …) | Compact constructor validates invariants at construction time. No setter, no half-constructed object. `equals` and `hashCode` for free — necessary for test assertions. |
| **StructuredTaskScope** | `Broker.java` — `new StructuredTaskScope.ShutdownOnFailure()` | The accept loop is a child task. `stop()` closes the channel; the scope join ensures no thread outlives the broker. Manual `CompletableFuture` chains can't guarantee this. |
| **Packed `AtomicLong`** | `TokenBucketRateLimiter.java` | Token count × 1000 in high 32 bits, timestamp in low 32 bits — one CAS covers both. Two separate atomics create a TOCTOU window: a thread can read tokens, another refills, both write back → double-refill. |
| **`FileChannel` + `MappedByteBuffer`** | `SegmentFile.java` | `MappedByteBuffer` reads bypass user-space copies; the OS page cache serves them directly. `FileChannel.write()` drains in a loop because a single call is not guaranteed to fully drain the buffer — a correctness requirement, not an optimization. |

---

## Why Each Decision Was Made

### Virtual Threads (Project Loom)

Traditional thread pools cap concurrency. A 200-thread pool serving 10,000 producers means each thread cycles through 50 connections, adding scheduling latency. Virtual threads (< 1 KB stack, yield on I/O) let the JVM schedule 10,000 simultaneous blocking reads with only as many OS threads as CPUs. `newVirtualThreadPerTaskExecutor()` is a one-liner that turns a sequential handler into a concurrent one.

### Sealed Interfaces + Exhaustive Switch

Kafka's protocol has 119 request types; adding one requires updating every place the type is switched on, with no compiler help. The sealed interface closes that gap: `BrokerMessage` permits exactly 8 types, and the `switch` in `BrokerConnectionHandler` is verified exhaustive at build time. It is impossible to ship a new request type without updating the dispatch — a correctness constraint the language enforces, not a code convention.

### Memory-Mapped Log Storage

`FileOutputStream.write()` copies bytes: user space → kernel buffer → disk. `FileChannel.map()` eliminates the user-space copy: the OS page cache is the buffer. On reads, `MappedByteBuffer` serves bytes directly from cache — no read() syscall at all when the page is warm. The SparseOffsetIndex (one entry per 1,000 messages) reduces the scan cost from O(messages) to O(messages/1000) for arbitrary-offset lookups, while keeping the index file small enough to keep fully in memory.

### Token Bucket Rate Limiter

Two separate atomics for token count and timestamp create a classic TOCTOU race: thread A reads 5 tokens and 100ms elapsed, thread B reads the same state, both add 10 refilled tokens, both write 15 — the bucket now holds 15, not 5. Packing both into one `long` (high 32 bits = tokens × 1000, low 32 bits = timestamp modulo 2³²) makes the read-compute-write CAS loop atomic. The ×1000 fixed-point scale avoids floating-point accumulation: `refill_per_ms = rate` (integer, exact). The 32-bit timestamp wraps every 49 days; int subtraction handles wrap correctly at all boundaries.

### Exponential Backoff with Full Jitter (ConduitProducer)

Pure exponential backoff synchronizes retries: all failed producers retry at the same intervals, spiking load exactly when the broker is recovering. Full jitter — random delay in [0, min(base×2ⁿ, max)] — spreads retries uniformly. AWS documented this in "Exponential Backoff And Jitter" (2015). The producer absorbs rate-limited responses transparently; callers see only `Future<Long>` offset.

### Iterative SCC (Tarjan's Algorithm)

Tarjan's algorithm on a fraud transaction graph is naturally recursive. Java's default stack depth is ~500-1000 frames; a connected merchant cluster of 10,000 transactions would stack-overflow. The work-stack Frame pattern replaces function call frames with explicit heap objects, giving O(n) stack memory on the heap (bounded by JVM max heap) instead of O(depth) on the call stack (bounded by `-Xss`).

---

## Module Structure

```
conduit-platform/
├── conduit-core/          Protocol, log, broker, rate limiter, consumer groups
├── conduit-client/        ConduitProducer + ConduitConsumer SDK
├── conduit-bench/         JMH benchmarks (ProduceThroughput, FetchLatency)
├── merchantrisk-core/     Rule engine, velocity checker, circuit breaker
├── merchantrisk-spring/   Spring Boot REST demo (POST /evaluate)
└── benchmarks/results.txt Real JMH output — committed, not fabricated
```

---

## Test Coverage

52 tests passing across conduit-core and conduit-client:

| Suite | Tests | What it covers |
|---|---|---|
| `FrameCodecTest` | 12 | Encode → decode round-trip for all 8 message types; corrupt frame throws |
| `ProtocolRequestsTest` | 12 | Compact constructor validation for every request record |
| `ResponseTypesTest` | 7 | Response record validation |
| `SegmentFileTest` | 7 | 10K appends, reopen persistence, `isFull()`, unknown offset rejection |
| `PartitionLogTest` | 6 | Multi-segment roll, cross-segment reads, retention deletion |
| `TokenBucketRateLimiterTest` | 5 | Drain, refill, cap, isolation, **20 threads → exactly 10 succeed** |
| `ClientSDKIT` | 3 | 100 produce → consume in order; offset resume after commit |

---

## Running the Benchmarks

```bash
mvn clean package -pl conduit-bench -DskipTests
java --enable-preview -jar conduit-bench/target/benchmarks.jar \
  -wi 3 -i 5 -f 1 -rf text -rff benchmarks/results.txt
```

Results land in `benchmarks/results.txt`.

---

## What's Still In Progress

| Phase | Description |
|---|---|
| M1-M5 | MerchantRisk rule engine (YAML DSL → sealed RuleCondition tree, exhaustive evaluator) |
| M6 | Async decision publishing to `merchant.risk.decisions` via ConduitProducer |
| M7 | Spring Boot demo: `POST /evaluate` → RiskDecision JSON |
| M8 | docker-compose (3-node cluster + Prometheus + Grafana) |
| C8 | Raft-lite leader election (RaftLiteNode with AtomicReference<RaftState>) |
| RingWatch | Iterative Tarjan SCC over real-time transaction stream |

The single-node broker (Phases C1–C7) is complete, tested, and benchmarked. Everything above it is additive.
