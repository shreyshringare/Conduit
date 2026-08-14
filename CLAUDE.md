# Claude Code — Conduit + MerchantRisk Build Instructions

Read this entire file before doing anything. This is your complete
operating manual for this project. Follow it exactly.

---

## What you are building

A payment risk platform in Java 21, structured as a Maven multi-module
project. Two integrated components:

- **Conduit** — distributed message broker from scratch. Custom binary TCP
  protocol, memory-mapped append-only log storage via FileChannel +
  MappedByteBuffer, virtual thread-per-connection accept loop, token bucket
  rate limiter, Raft-lite leader election, consumer groups, RocksDB offset store.

- **MerchantRisk** — embeddable Java rule engine. YAML DSL parsed into a
  sealed RuleCondition tree, CAS-based sliding-window velocity checker,
  per-merchant circuit breaker. p999 < 200ms hard SLA.

- **RingWatch** — virtual thread subscribing to merchant.transactions topic,
  running bounded-window iterative Tarjan's SCC to detect fraud rings in real
  time.

- **MCP Server** — hand-rolled JSON-RPC 2.0 server exposing cluster health
  tools.

---

## Your operating loop

You work in phases. Each phase has:
- A list of files to create
- A gate (tests that must pass before the phase is complete)

**For every phase, follow this exact loop:**

```
1. PLAN    — list every file you will create and why
2. IMPLEMENT — create files one at a time, smallest dependency first
3. COMPILE — run: mvn clean compile
             if it fails, fix immediately before continuing
4. TEST    — run: mvn test -pl <module>
             if tests fail, fix immediately before continuing
5. GATE    — verify the specific gate condition for this phase
             if gate fails, do not move to next phase
6. COMMIT  — git add -A && git commit -m "feat(scope): description"
7. REPORT  — print: "Phase X complete. Gate passed. Starting Phase Y."
8. LOOP    — start next phase
```

Never skip a step. Never move to the next phase if the current gate fails.
Never generate a file and leave it with a TODO stub — implement it fully.

---

## Java 21 rules — enforced on every file

These are non-negotiable. Violating them defeats the purpose of the project.

| Rule | Where | What |
|---|---|---|
| Virtual threads | `Broker.java` | ONLY `Executors.newVirtualThreadPerTaskExecutor()`. Never `newFixedThreadPool`. |
| Sealed interface | `BrokerMessage.java` | `sealed interface` with all 8 types in `permits` clause. |
| Sealed interface | `RuleCondition.java` | `sealed interface` permitting And, Or, Not, Field only. |
| Sealed interface | `RiskDecision.java` | `sealed interface` with nested records Allow, Flag, Block. |
| Records | All wire + API types | Compact constructor validation. No setters. |
| Pattern matching switch | `BrokerConnectionHandler.java` | Exhaustive on BrokerMessage. Zero instanceof chains. |
| Pattern matching switch | `RuleEvaluator.java` | Exhaustive on RuleCondition. Zero instanceof chains. |
| MappedByteBuffer | `SegmentFile.java` | `FileChannel.map()` for reads. Never FileOutputStream. Never Files.write(). |
| AtomicReference | `RaftLiteNode.java` | `AtomicReference<RaftState>`. Never synchronized on state. |
| AtomicReference | `MerchantCircuitBreaker.java` | `AtomicReference<CircuitState>`. CAS for all transitions. |
| AtomicLong[] | `SlidingWindowVelocityChecker.java` | CAS circular buffer. Never synchronized on per-key window. |
| Packed AtomicLong | `TokenBucketRateLimiter.java` | Token count + timestamp in ONE AtomicLong. Never two separate atomics. |
| Iterative SCC | `SlidingWindowSCC.java` | Work-stack Frame pattern. Never recursive DFS. |
| StructuredTaskScope | `Broker.java` | Lifecycle management. No manual CompletableFuture chaining. |

---

## WHY comments — required on every non-trivial class

Every class with a design decision must have a block comment explaining it.
Format:

```java
/**
 * WHY [TECHNOLOGY/PATTERN]:
 * [2-3 sentences explaining the choice]
 *
 * WHY NOT [ALTERNATIVE]:
 * [1-2 sentences on the rejected alternative]
 */
```

These comments are interview prep embedded in the codebase.
Do not skip them. Do not make them vague.

---

## Module structure

```
conduit-platform/
├── pom.xml                         ← multi-module parent
├── CLAUDE.md                       ← this file
├── conduit-core/
│   ├── pom.xml
│   └── src/
│       ├── main/java/dev/conduit/
│       │   ├── Main.java
│       │   ├── broker/
│       │   │   ├── Broker.java
│       │   │   ├── BrokerConfig.java
│       │   │   ├── BrokerConnectionHandler.java
│       │   │   └── ClusterHealth.java
│       │   ├── protocol/
│       │   │   ├── BrokerMessage.java
│       │   │   ├── ProduceRequest.java
│       │   │   ├── FetchRequest.java
│       │   │   ├── OffsetCommitRequest.java
│       │   │   ├── OffsetFetchRequest.java
│       │   │   ├── JoinGroupRequest.java
│       │   │   ├── HeartbeatRequest.java
│       │   │   ├── LeaveGroupRequest.java
│       │   │   ├── TopicCreateRequest.java
│       │   │   ├── ProduceResponse.java
│       │   │   ├── FetchResponse.java
│       │   │   ├── RateLimitedResponse.java
│       │   │   ├── BrokerResponse.java
│       │   │   ├── MessageTypes.java
│       │   │   ├── FrameDecoder.java
│       │   │   └── FrameEncoder.java
│       │   ├── log/
│       │   │   ├── SegmentFile.java
│       │   │   ├── SparseOffsetIndex.java
│       │   │   ├── PartitionLog.java
│       │   │   └── LogRetentionManager.java
│       │   ├── topic/
│       │   │   ├── TopicManager.java
│       │   │   └── PartitionAssignment.java
│       │   ├── consumer/
│       │   │   ├── ConsumerGroupCoordinator.java
│       │   │   ├── GroupMembership.java
│       │   │   └── OffsetStore.java
│       │   ├── election/
│       │   │   ├── RaftLiteNode.java
│       │   │   ├── RaftState.java
│       │   │   └── VoteRequest.java
│       │   ├── cluster/
│       │   │   ├── ClusterManager.java
│       │   │   ├── ISRTracker.java
│       │   │   └── ReplicationPipeline.java
│       │   ├── ratelimit/
│       │   │   ├── TokenBucketRateLimiter.java
│       │   │   ├── ConnectionRateLimits.java
│       │   │   ├── RateLimitConfig.java
│       │   │   └── RateLimitExceededException.java
│       │   ├── metrics/
│       │   │   └── BrokerMetrics.java
│       │   ├── ringwatch/
│       │   │   ├── RingWatchConsumer.java
│       │   │   ├── IncrementalGraph.java
│       │   │   ├── SlidingWindowSCC.java
│       │   │   ├── FraudRing.java
│       │   │   └── FraudRingDetectedEvent.java
│       │   └── mcp/
│       │       ├── MCPServer.java
│       │       ├── MCPTools.java
│       │       └── MCPValidation.java
│       └── test/java/dev/conduit/
│           ├── protocol/FrameCodecTest.java
│           ├── log/SegmentFileTest.java
│           ├── log/PartitionLogTest.java
│           ├── consumer/ConsumerGroupTest.java
│           ├── election/RaftLiteTest.java
│           ├── ratelimit/TokenBucketRateLimiterTest.java
│           └── ringwatch/SCCCorrectnessTest.java
├── conduit-client/
│   ├── pom.xml
│   └── src/main/java/dev/conduit/client/
│       ├── ConduitProducer.java
│       ├── ConduitConsumer.java
│       ├── ProducerConfig.java
│       ├── ConsumerConfig.java
│       ├── ConsumerRecord.java
│       ├── OffsetReset.java
│       └── RetryPolicy.java
├── conduit-bench/
│   ├── pom.xml
│   └── src/main/java/dev/conduit/bench/
│       ├── ProduceThroughputBenchmark.java
│       └── FetchLatencyBenchmark.java
├── merchantrisk-core/
│   ├── pom.xml
│   └── src/
│       ├── main/java/dev/conduit/merchantrisk/
│       │   ├── MerchantRiskEngine.java
│       │   ├── MerchantRiskConfig.java
│       │   ├── api/
│       │   │   ├── TransactionRequest.java
│       │   │   ├── TransactionContext.java
│       │   │   └── RiskDecision.java
│       │   ├── rules/
│       │   │   ├── RuleCondition.java
│       │   │   ├── AndCondition.java
│       │   │   ├── OrCondition.java
│       │   │   ├── NotCondition.java
│       │   │   ├── FieldCondition.java
│       │   │   ├── RiskRule.java
│       │   │   ├── RuleEvaluator.java
│       │   │   ├── RuleLoader.java
│       │   │   └── Operator.java
│       │   ├── velocity/
│       │   │   ├── SlidingWindowVelocityChecker.java
│       │   │   └── VelocityRule.java
│       │   ├── circuit/
│       │   │   ├── MerchantCircuitBreaker.java
│       │   │   └── CircuitState.java
│       │   └── event/
│       │       ├── RiskEventPublisher.java
│       │       └── CircuitEvent.java
│       └── test/java/dev/conduit/merchantrisk/
│           ├── rules/RuleEvaluatorTest.java
│           ├── rules/RuleLoaderTest.java
│           ├── velocity/VelocityCheckerTest.java
│           └── circuit/CircuitBreakerTest.java
├── merchantrisk-spring/
│   ├── pom.xml
│   └── src/main/
│       ├── java/dev/conduit/demo/
│       │   ├── PaymentGatewayController.java
│       │   └── MerchantRiskAutoConfiguration.java
│       └── resources/
│           ├── application.yml
│           └── merchantrisk-rules.yml
├── benchmarks/
│   └── results.txt
└── docker-compose.yml
```

---

## Wire protocol — exact byte layout

Every TCP frame (client → broker):
```
[4 bytes: payload_length  big-endian int]
[2 bytes: message_type    big-endian short]
[4 bytes: correlation_id  big-endian int]
[N bytes: payload]
```

ProduceRequest payload:
```
[2 bytes: topic_len]
[topic_len bytes: topic UTF-8]
[4 bytes: partition]
[1 byte:  requires_ack  0x01=true 0x00=false]
[4 bytes: message_len]
[message_len bytes: message bytes]
```

FetchRequest payload:
```
[2 bytes: topic_len]
[topic_len bytes: topic UTF-8]
[4 bytes: partition]
[8 bytes: offset  big-endian long]
[4 bytes: max_bytes]
```

Always use `DataInputStream.readFully()` for socket reads.
Always loop on `FileChannel.write()` until buffer is drained.

---

## On-disk segment format

Each record in a `.log` file:
```
[8 bytes: offset          big-endian long, monotonically increasing]
[4 bytes: payload_length  big-endian int]
[N bytes: payload]
```

Sparse index (`.index` file) — one entry per 1000 messages:
```
[8 bytes: offset]
[8 bytes: byte_position_in_log_file]
```

Segment file path: `{logDir}/{topic}-{partition}/{baseOffset:020d}.log`
Example: `data/merchant.transactions-0/00000000000000000000.log`

---

## Conduit topics — fixed names, do not rename

| Topic | Producer | Content |
|---|---|---|
| `merchant.transactions` | MerchantRisk (pre-eval) | Raw TransactionRequest JSON bytes |
| `merchant.risk.decisions` | MerchantRisk (post-eval) | RiskDecision + reason + ruleId + evaluationMs |
| `merchant.circuit.events` | CircuitBreaker | CircuitEvent: merchantId, oldState, newState, fraudRate |
| `fraud.alerts` | RingWatch | FraudRingDetectedEvent: ring, size, totalFlow |
| `fraud.alerts.dlq` | RingWatch on failure | Same — never silently dropped |

---

## YAML DSL schema for MerchantRisk

File: `merchantrisk-spring/src/main/resources/merchantrisk-rules.yml`

```yaml
rules:
  - id: high_value_international
    priority: 1
    condition:
      and:
        - field: amount
          operator: GREATER_THAN
          value: 50000
        - field: card_country
          operator: NOT_EQUALS
          value: "IN"
    action: FLAG
    reason: "High value international transaction"

  - id: new_merchant_large_txn
    priority: 2
    condition:
      and:
        - field: merchant_age_days
          operator: LESS_THAN
          value: 30
        - field: amount
          operator: GREATER_THAN
          value: 10000
    action: BLOCK
    reason: "New merchant attempting large transaction"

  - id: suspicious_hour
    priority: 3
    condition:
      and:
        - field: hour_of_day
          operator: BETWEEN
          value: [2, 4]
        - field: amount
          operator: GREATER_THAN
          value: 5000
    action: FLAG
    reason: "Late night high-value transaction"

velocity:
  - id: device_velocity
    key_fields: [device_id]
    max_count: 5
    window_seconds: 60
    action: FLAG

  - id: merchant_high_value_velocity
    key_fields: [merchant_id]
    max_count: 3
    window_seconds: 300
    action: BLOCK

circuit_breaker:
  fraud_rate_threshold: 0.10
  evaluation_window: 100
  cooldown_seconds: 300
```

Supported operators: `GREATER_THAN`, `LESS_THAN`, `EQUALS`, `NOT_EQUALS`,
`BETWEEN`, `IN`, `NOT_IN`

Supported TransactionRequest fields: `amount`, `card_country`,
`merchant_age_days`, `hour_of_day`, `device_id`, `merchant_id`,
`card_bin`, `is_international`

---

## Phase definitions and gates

### Phase C1 — Protocol layer
**Goal:** All wire types defined. Frame encode/decode working.

Files (in this order):
1. `protocol/BrokerResponse.java` — marker interface
2. `protocol/MessageTypes.java` — short constants only
3. `protocol/BrokerMessage.java` — sealed interface, 8 permits
4. `protocol/ProduceRequest.java` — record, compact constructor validates topic not blank, partition >= 0, payload not empty
5. `protocol/FetchRequest.java` — record, validates topic, partition >= 0, offset >= 0, maxBytes > 0
6. `protocol/OffsetCommitRequest.java` — record
7. `protocol/OffsetFetchRequest.java` — record
8. `protocol/JoinGroupRequest.java` — record
9. `protocol/HeartbeatRequest.java` — record
10. `protocol/LeaveGroupRequest.java` — record
11. `protocol/TopicCreateRequest.java` — record, validates partitions > 0
12. `protocol/ProduceResponse.java` — record implements BrokerResponse
13. `protocol/FetchResponse.java` — record implements BrokerResponse
14. `protocol/RateLimitedResponse.java` — record implements BrokerResponse
15. `protocol/FrameDecoder.java` — DataInputStream.readFully(), switch on message_type
16. `protocol/FrameEncoder.java` — encodes BrokerResponse to DataOutputStream

**Gate:** `FrameCodecTest.java`
- Encode each of the 8 request types to ByteArrayOutputStream
- Decode from ByteArrayInputStream
- Assert decoded record equals original (field by field)
- Assert corrupt frame (wrong payload_length) throws IOException
- All 8 types must pass

Run: `mvn test -pl conduit-core -Dtest=FrameCodecTest`

---

### Phase C2 — Segment file storage
**Goal:** Append-only log segment working on disk.

Files:
1. `log/SegmentFile.java` — FileChannel + MappedByteBuffer, append(), readAt(), isFull(), flush(), close()

**Gate:** `SegmentFileTest.java`
- Write 10,000 messages with sequential offsets
- Read back every message by offset, assert payload matches
- Write 1 more message after filling to ~80% capacity
- Close and reopen the file (new SegmentFile instance, same path)
- Read offset 0 and offset 9999 from the reopened file, assert match

Run: `mvn test -pl conduit-core -Dtest=SegmentFileTest`

---

### Phase C3 — Partition log + index
**Goal:** Multi-segment log with sparse index working.

Files:
1. `log/SparseOffsetIndex.java` — appends [offset, bytePos] every 1000 messages, floor lookup
2. `log/PartitionLog.java` — manages active segment, rolls on isFull(), delegates read to correct segment via index
3. `log/LogRetentionManager.java` — deletes segments where baseOffset < (latestOffset - retentionMessages)

**Gate:** `PartitionLogTest.java`
- Write enough messages to create at least 3 segments
- Read a message from the first segment by offset — correct
- Read a message from the second segment by offset — correct
- Read a message from the third segment by offset — correct
- Assert exactly 3 segment files exist on disk
- Run LogRetentionManager with retentionMessages=1000, assert oldest segment deleted

Run: `mvn test -pl conduit-core -Dtest=PartitionLogTest`

---

### Phase C4 — Rate limiter
**Goal:** Token bucket rate limiter working, CAS-based, packed AtomicLong.

Files:
1. `ratelimit/RateLimitConfig.java` — record, compact constructor validates all fields > 0
2. `ratelimit/RateLimitExceededException.java`
3. `ratelimit/TokenBucketRateLimiter.java` — packed AtomicLong (high 32 = tokens×1000, low 32 = timestamp ms), tryAcquire()
4. `ratelimit/ConnectionRateLimits.java` — record holding produce + fetch limiters
5. `ratelimit/RateLimitConfig.java` — static defaults() method

**Gate:** `TokenBucketRateLimiterTest.java`
- capacity=5, rate=1/sec: 5 calls → all true; 6th → false
- capacity=10, rate=100/sec: drain bucket, sleep 110ms, 10 more → all true (refilled)
- capacity=5, rate=1000/sec: idle 1 second, only 5 tokens available (cap enforced)
- Two separate instances: draining one does not affect other
- Concurrent: 20 threads calling tryAcquire() simultaneously on capacity=10 → exactly 10 return true

Run: `mvn test -pl conduit-core -Dtest=TokenBucketRateLimiterTest`

---

### Phase C5 — Broker + connection handler
**Goal:** Single-node broker accepting TCP connections, dispatching via exhaustive pattern matching, rate limiting in place.

Files:
1. `broker/ClusterHealth.java` — record
2. `broker/BrokerConfig.java` — record with RateLimitConfig field, defaults()
3. `metrics/BrokerMetrics.java` — Prometheus counters: messages_produced_total, messages_fetched_total, rate_limited_requests_total, active_connections
4. `consumer/OffsetStore.java` — RocksDB wrapper: put(group, topic, partition, offset), get(group, topic, partition)
5. `topic/TopicManager.java` — createTopic(), getPartitionLog(), listTopics(), topicCount()
6. `topic/PartitionAssignment.java` — assigns partitions round-robin to consumer group members
7. `broker/BrokerConnectionHandler.java` — exhaustive pattern matching switch on BrokerMessage, rate check on ProduceRequest and FetchRequest only
8. `broker/Broker.java` — ServerSocketChannel, Executors.newVirtualThreadPerTaskExecutor(), StructuredTaskScope for lifecycle
9. `Main.java` — parse --node-id, --port, --metrics-port from args, start Broker

**Gate:** Manual TCP test (write this as `integration/SingleNodeIT.java`)
- Start broker on port 9092 in a background thread
- Connect raw Socket to localhost:9092
- Send valid ProduceRequest binary frame for topic "test", partition 0, payload "hello"
- Read ProduceResponse, assert offset == 0, no error
- Send FetchRequest for topic "test", partition 0, offset 0
- Read FetchResponse, assert payload == "hello"
- Send 10 ProduceRequests rapidly with rate limiter capacity=3 → at least 7 return RateLimitedResponse

Run: `mvn test -pl conduit-core -Dtest=SingleNodeIT`

---

### Phase C6 — Client SDK
**Goal:** ConduitProducer and ConduitConsumer hiding the binary protocol.

Files:
1. `client/OffsetReset.java` — enum: EARLIEST, LATEST
2. `client/ConsumerRecord.java` — record: offset, topic, partition, payload
3. `client/RetryPolicy.java` — exponential backoff with jitter, maxAttempts, baseDelayMs
4. `client/ProducerConfig.java` — record: brokerAddress, lingerMs, batchSizeBytes, retryPolicy
5. `client/ConsumerConfig.java` — record: brokerAddress, topic, consumerGroup, autoOffsetReset, pollTimeoutMs
6. `client/ConduitProducer.java` — batches messages up to lingerMs or batchSizeBytes, sends as ProduceRequests, returns Future<Long> offset, handles RateLimitedResponse with RetryPolicy backoff
7. `client/ConduitConsumer.java` — sends JoinGroupRequest on first poll(), sends FetchRequest per partition, sends HeartbeatRequest every 3s in background virtual thread, commitOffset() sends OffsetCommitRequest

**Gate:** `integration/ClientSDKIT.java`
- Start broker
- Create ConduitProducer, send 100 messages to "sdk-test" topic
- Create ConduitConsumer in group "sdk-group" on "sdk-test"
- poll() in a loop until 100 records received
- Assert all 100 payloads received, offsets 0–99, in order
- commitOffset() succeeds
- Second consumer with same group on same topic starts from offset 100 (committed)

Run: `mvn test -pl conduit-client -Dtest=ClientSDKIT`

---

### Phase C7 — JMH Benchmarks
**Goal:** Real benchmark numbers committed to repo.

Files:
1. `bench/ProduceThroughputBenchmark.java` — @Benchmark, @BenchmarkMode(Mode.Throughput), 100B and 1KB payloads
2. `bench/FetchLatencyBenchmark.java` — @Benchmark, @BenchmarkMode(Mode.SampleTime), @OutputTimeUnit(MILLISECONDS)

Run benchmarks:
```bash
mvn clean package -pl conduit-bench -DskipTests
java -jar conduit-bench/target/benchmarks.jar -wi 3 -i 5 -f 1 \
  -rf text -rff benchmarks/results.txt
```

**Gate:** `benchmarks/results.txt` exists and is committed. Contains real
throughput and latency numbers. Produce throughput must be > 50,000 msg/sec
(any number above this is fine — commit the real result).

Commit: `git add benchmarks/results.txt && git commit -m "perf(bench): add JMH baseline results"`

---

### Phase M1 — Rule engine types
**Goal:** Sealed RuleCondition hierarchy + exhaustive evaluator.

Files:
1. `merchantrisk/rules/Operator.java` — enum: GREATER_THAN, LESS_THAN, EQUALS, NOT_EQUALS, BETWEEN, IN, NOT_IN
2. `merchantrisk/rules/RuleCondition.java` — sealed interface permitting And, Or, Not, Field
3. `merchantrisk/rules/AndCondition.java` — record(List<RuleCondition>), compact constructor validates non-empty
4. `merchantrisk/rules/OrCondition.java` — record(List<RuleCondition>)
5. `merchantrisk/rules/NotCondition.java` — record(RuleCondition condition)
6. `merchantrisk/rules/FieldCondition.java` — record(String field, Operator operator, Object value), compact constructor validates field not blank
7. `merchantrisk/rules/RiskRule.java` — record(String id, int priority, RuleCondition condition, String action, String reason)
8. `merchantrisk/api/TransactionContext.java` — record holding all evaluatable fields as a flat map: Map<String, Object>
9. `merchantrisk/rules/RuleEvaluator.java` — exhaustive pattern matching switch on RuleCondition, evaluates FieldCondition by looking up field in TransactionContext map

**Gate:** `rules/RuleEvaluatorTest.java`
- AND(amount > 50000, country != "IN") with amount=60000, country="US" → true
- AND(amount > 50000, country != "IN") with amount=60000, country="IN" → false
- OR(amount > 50000, country != "IN") with amount=40000, country="US" → true
- NOT(amount > 50000) with amount=60000 → false
- BETWEEN operator: hour_of_day BETWEEN [2,4] with hour=3 → true, hour=5 → false
- IN operator: card_country IN ["US","GB"] with country="US" → true, "IN" → false
- Nested: AND(OR(a,b), NOT(c)) — verify correct evaluation

Run: `mvn test -pl merchantrisk-core -Dtest=RuleEvaluatorTest`

---

### Phase M2 — YAML rule loader
**Goal:** Load merchantrisk-rules.yml into RiskRule list.

Files:
1. `merchantrisk/rules/RuleLoader.java` — SnakeYAML parsing → RuleCondition tree, validates all required fields present, throws InvalidRuleConfigException on malformed config, supports reload()

**Gate:** `rules/RuleLoaderTest.java`
- Load the sample merchantrisk-rules.yml
- Assert 3 rules loaded (high_value_international, new_merchant_large_txn, suspicious_hour)
- Assert 2 velocity rules loaded
- Assert circuit breaker config loaded: threshold=0.10, window=100, cooldown=300
- Evaluate "high_value_international" rule against a matching context → FLAG
- Evaluate "new_merchant_large_txn" against a matching context → BLOCK
- Malformed YAML (missing required field) → InvalidRuleConfigException thrown
- reload() picks up modified rules without restart

Run: `mvn test -pl merchantrisk-core -Dtest=RuleLoaderTest`

---

### Phase M3 — Velocity checker
**Goal:** CAS circular buffer velocity checker, lock-free.

Files:
1. `merchantrisk/velocity/VelocityRule.java` — record
2. `merchantrisk/velocity/SlidingWindowVelocityChecker.java` — ConcurrentHashMap<String, AtomicLong[]>, CAS-based circular buffer, checkAndRecord(key) → boolean

**Gate:** `velocity/VelocityCheckerTest.java`
- max=5, window=60s: 5 calls same key → false (not exceeded); 6th → true (exceeded)
- max=5, window=1s: make 5 calls, sleep 1100ms, make 5 more → false (window expired)
- Different keys do not affect each other
- Concurrent: 10 threads each making 1 call per key simultaneously → no exception, correct count
- max=3, window=60s: 3 calls → false; 4th → true; sleep window; 3 more → false again

Run: `mvn test -pl merchantrisk-core -Dtest=VelocityCheckerTest`

---

### Phase M4 — Circuit breaker
**Goal:** Per-merchant circuit breaker with AtomicReference state machine.

Files:
1. `merchantrisk/circuit/CircuitState.java` — enum: CLOSED, OPEN, HALF_OPEN
2. `merchantrisk/circuit/MerchantCircuitBreaker.java` — AtomicReference<CircuitState> per merchant, isOpen(), recordOutcome(), CAS transitions, publishes CircuitEvent placeholder (real publish wired in M6)
3. `merchantrisk/event/CircuitEvent.java` — record: merchantId, oldState, newState, fraudRate, timestamp

**Gate:** `circuit/CircuitBreakerTest.java`
- threshold=0.10, window=10, cooldown=500ms
- Record 10 outcomes: 1 fraud → rate=0.10 → circuit stays CLOSED (threshold is >0.10, not >=)
- Record 10 outcomes: 2 fraud → rate=0.20 → circuit trips to OPEN
- isOpen("merchant") returns true immediately after trip
- Sleep 600ms → isOpen() returns false (HALF_OPEN)
- recordOutcome(false) → transitions to CLOSED
- Record 2 more fraud of 10 → trips again
- Concurrent: 50 threads all calling recordOutcome(true) simultaneously → exactly one CLOSED→OPEN transition (one CircuitEvent published)

Run: `mvn test -pl merchantrisk-core -Dtest=CircuitBreakerTest`

---

### Phase M5 — MerchantRiskEngine (wires M1–M4)
**Goal:** Public API working end-to-end. p999 < 200ms.

Files:
1. `merchantrisk/api/TransactionRequest.java` — record: merchantId, deviceId, amount, cardCountry, hourOfDay, merchantAgeDays, cardBin, isInternational — compact constructor validates merchantId and deviceId not blank, amount >= 0
2. `merchantrisk/api/RiskDecision.java` — sealed interface with nested records Allow(merchantId, evaluationMs), Flag(merchantId, reason, ruleId, evaluationMs), Block(merchantId, reason, ruleId, evaluationMs)
3. `merchantrisk/MerchantRiskConfig.java` — record: rulesPath, conduitBrokerAddress (nullable for standalone mode)
4. `merchantrisk/MerchantRiskEngine.java` — builder pattern, loads rules via RuleLoader, evaluates via RuleEvaluator, checks velocity, checks circuit breaker, returns RiskDecision; publishes async (stub for now, wired in M6); records evaluation latency

**Gate:**
- Unit test: evaluate() returns Allow/Flag/Block correctly for known inputs matching the sample rules
- p999 latency test: 10,000 calls in a loop with timing, assert p999 < 200ms
- Null merchantId → IllegalArgumentException from compact constructor, not NPE inside engine
- Circuit OPEN → Block returned immediately without rule evaluation (short-circuit)
- Rule priority: if both FLAG and BLOCK rules match, BLOCK wins

Run: `mvn test -pl merchantrisk-core`

---

### Phase M6 — Conduit integration
**Goal:** MerchantRisk decisions published to Conduit topics asynchronously.

Files:
1. `merchantrisk/event/RiskEventPublisher.java` — holds ConduitProducer, publishDecision() sends RiskDecision to merchant.risk.decisions async (virtual thread), publishCircuitEvent() sends to merchant.circuit.events async; failed publishes logged, never thrown to caller
2. Wire RiskEventPublisher into MerchantRiskEngine (injected via builder)
3. Wire CircuitEvent publishing into MerchantCircuitBreaker (callback/listener pattern)

**Gate:** `integration/MerchantRiskConduitIT.java`
- Start Conduit broker
- Create MerchantRiskEngine with broker address
- Call evaluate() with a FLAG-triggering input
- Create ConduitConsumer on merchant.risk.decisions
- Poll for up to 2 seconds, assert one record received
- Assert record payload deserializes to a RiskDecision.Flag with correct ruleId
- Trip circuit breaker → poll merchant.circuit.events → assert CircuitEvent received

Run: `mvn verify -pl merchantrisk-core -Dtest=MerchantRiskConduitIT`

---

### Phase M7 — Spring Boot demo
**Goal:** Working REST endpoint. `mvn spring-boot:run` and curl works.

Files:
1. `merchantrisk-spring/src/main/resources/merchantrisk-rules.yml` — full sample rules
2. `merchantrisk-spring/src/main/resources/application.yml`:
   ```yaml
   server.port: 8090
   merchantrisk:
     rules-path: classpath:merchantrisk-rules.yml
     conduit-broker: localhost:9092
   conduit:
     node-id: broker-1
     port: 9092
     metrics-port: 8080
   ```
3. `demo/MerchantRiskAutoConfiguration.java` — @Configuration, @Bean for MerchantRiskEngine
4. `demo/PaymentGatewayController.java` — POST /evaluate, accepts TransactionRequest JSON, returns RiskDecision JSON

**Gate:** Manual curl test (document in README):
```bash
mvn spring-boot:run -pl merchantrisk-spring &
curl -X POST http://localhost:8090/evaluate \
  -H "Content-Type: application/json" \
  -d '{"merchantId":"m1","deviceId":"d1","amount":75000,"cardCountry":"US","hourOfDay":14,"merchantAgeDays":60}'
# Expected: {"type":"FLAG","reason":"High value international transaction",...}
```
Assert response is valid JSON with type, reason, ruleId, evaluationMs fields.

---

### Phase M8 — README + docker-compose
**Goal:** Project is cloneable and runnable in 3 commands.

Files:
1. `docker-compose.yml` — conduit-1 (port 9092), conduit-2 (9093), conduit-3 (9094), prometheus, grafana
2. `prometheus.yml` — scrape conduit-1:8080, conduit-2:8081, conduit-3:8082
3. `README.md` — exact content specified below

**README.md must contain exactly these sections:**
```markdown
# Conduit + MerchantRisk

> [one-line pitch]

## Quick Start
git clone ...
cd conduit-platform && mvn clean package -DskipTests
docker-compose up

## Demo
[curl command from M7 gate]

## Architecture
[ASCII diagram]

## Benchmark Results
[contents of benchmarks/results.txt]

## Java 21 Design Decisions
[table: feature → where used → why]

## Why each decision was made
[virtual threads, sealed interfaces, MappedByteBuffer,
 token bucket, iterative SCC, YAML DSL — one paragraph each]
```

**Gate:** Run these 3 commands from a fresh clone in a temp directory.
Assert Spring Boot starts, curl returns valid JSON, no errors.

---

## What not to do — enforced

- NEVER use `instanceof` where sealed interface + pattern matching applies
- NEVER use `synchronized` on the hot path where AtomicReference/AtomicLong applies
- NEVER use `Files.write()` or `FileOutputStream` in SegmentFile
- NEVER use recursive DFS in SlidingWindowSCC
- NEVER swallow exceptions in RingWatch consumer loop — route to DLQ topic
- NEVER block the evaluate() call path with synchronous Conduit publishes
- NEVER add Spring dependency to merchantrisk-core module
- NEVER generate TODO stub implementations — implement fully or skip the file
- NEVER move to the next phase if the current gate is failing
- NEVER use two separate AtomicLongs for token + timestamp — TOCTOU window

---

## Approved dependencies (pom.xml only)

```xml
<!-- conduit-core -->
<dependency>org.rocksdb:rocksdbjni:8.3.2</dependency>
<dependency>io.prometheus:simpleclient:0.16.0</dependency>
<dependency>io.prometheus:simpleclient_httpserver:0.16.0</dependency>
<dependency>com.fasterxml.jackson.core:jackson-databind:2.17.0</dependency>

<!-- merchantrisk-core -->
<dependency>org.yaml:snakeyaml:2.2</dependency>

<!-- test scope all modules -->
<dependency>org.junit.jupiter:junit-jupiter:5.10.2</dependency>
<dependency>org.testcontainers:testcontainers:1.19.7</dependency>
<dependency>org.testcontainers:junit-jupiter:1.19.7</dependency>
<dependency>net.jqwik:jqwik:1.8.4</dependency>
<dependency>org.assertj:assertj-core:3.25.3</dependency>

<!-- conduit-bench -->
<dependency>org.openjdk.jmh:jmh-core:1.37</dependency>
<dependency>org.openjdk.jmh:jmh-generator-annprocess:1.37</dependency>

<!-- merchantrisk-spring only -->
<dependency>org.springframework.boot:spring-boot-starter-web:3.2.4</dependency>
```

Do not add any other dependency without asking.

---

## Commit message format

`type(scope): description`

Types: `feat` `fix` `test` `perf` `docs` `refactor` `chore`

Scopes: `protocol` `log` `broker` `consumer` `election` `cluster`
`ratelimit` `ringwatch` `mcp` `metrics` `client` `bench`
`merchantrisk-rules` `merchantrisk-velocity` `merchantrisk-circuit`
`merchantrisk-engine` `merchantrisk-spring` `integration`

Commit after every gate passes. Never commit broken code.
Never add Claude as co-author.

---

## Context compaction

When context is ~90% full, print exactly this and stop:

```
## COMPACT
Phase completed: [phase name and number]
Gate status: PASSED
Last file created: [filename]
Next phase: [phase name]
First file to create in next phase: [filename]
Run this to resume: mvn test -pl [module] -Dtest=[last passing test]
```

Then stop. Resume in the next context window by reading CLAUDE.md and
continuing from the next phase.

---

## Start here

You are starting from an empty directory with only this CLAUDE.md file.

**First action:** Create the Maven multi-module parent pom.xml with:
- groupId: dev.conduit
- artifactId: conduit-platform
- version: 1.0-SNAPSHOT
- Java 21 compiler settings (--enable-preview for StructuredTaskScope)
- modules: conduit-core, conduit-client, conduit-bench, merchantrisk-core, merchantrisk-spring
- dependencyManagement block with all approved dependencies

Then create each module's pom.xml.
Then start Phase C1.

Report your plan before writing any file.

<!-- GSD:project-start source:PROJECT.md -->
## Project

**Conduit + MerchantRisk**

A payment risk platform built entirely in Java 21, structured as a Maven
multi-module project: **Conduit**, a distributed message broker built from
scratch (custom binary TCP protocol, memory-mapped log storage, virtual
thread-per-connection, Raft-lite election, consumer groups), and
**MerchantRisk**, an embeddable fraud rule engine (YAML DSL, CAS velocity
checks, per-merchant circuit breaker) that runs on top of it. **RingWatch**
detects fraud rings via incremental Tarjan's SCC over Conduit's transaction
stream, and a hand-rolled MCP server exposes cluster health. This is a
portfolio project for SDE placements — every design decision must be
defensible line-by-line in a technical interview.

**Core Value:** A single-node Conduit broker with real TCP wire protocol, memory-mapped
durable log storage, and a MerchantRisk engine meeting its p999 < 200ms SLA —
fully benchmarked, fully tested, fully explainable — must work. Raft/cluster
features are additive; the single-node story is what has to be bulletproof.

### Constraints

- **Tech stack**: Java 21 only, Maven multi-module — no substituting frameworks for hand-rolled components (this is the entire premise of the portfolio project)
- **Performance**: MerchantRiskEngine.evaluate() p999 < 200ms is a hard SLA, benchmarked under 100 concurrent virtual-thread callers — not negotiable
- **Correctness discipline**: no TODO stubs, no vibecoding — every class implemented fully and explainable line-by-line before moving to the next
- **Compile/test discipline**: every commit must compile and pass its module's tests; no WIP commits that leave the build broken
- **Dependency governance**: only the approved dependency list in CLAUDE.md; new dependencies require explicit sign-off
<!-- GSD:project-end -->

<!-- GSD:stack-start source:STACK.md -->
## Technology Stack

Technology stack not yet documented. Will populate after codebase mapping or first phase.
<!-- GSD:stack-end -->

<!-- GSD:conventions-start source:CONVENTIONS.md -->
## Conventions

Conventions not yet established. Will populate as patterns emerge during development.
<!-- GSD:conventions-end -->

<!-- GSD:architecture-start source:ARCHITECTURE.md -->
## Architecture

Architecture not yet mapped. Follow existing patterns found in the codebase.
<!-- GSD:architecture-end -->

<!-- GSD:skills-start source:skills/ -->
## Project Skills

No project skills found. Add skills to any of: `.claude/skills/`, `.agents/skills/`, `.cursor/skills/`, `.github/skills/`, or `.codex/skills/` with a `SKILL.md` index file.
<!-- GSD:skills-end -->

<!-- GSD:workflow-start source:GSD defaults -->
## GSD Workflow Enforcement

Before using Edit, Write, or other file-changing tools, start work through a GSD command so planning artifacts and execution context stay in sync.

Use these entry points:
- `/gsd-quick` for small fixes, doc updates, and ad-hoc tasks
- `/gsd-debug` for investigation and bug fixing
- `/gsd-execute-phase` for planned phase work

Do not make direct repo edits outside a GSD workflow unless the user explicitly asks to bypass it.
<!-- GSD:workflow-end -->

<!-- GSD:profile-start -->
## Developer Profile

> Profile not yet configured. Run `/gsd-profile-user` to generate your developer profile.
> This section is managed by `generate-claude-profile` -- do not edit manually.
<!-- GSD:profile-end -->
