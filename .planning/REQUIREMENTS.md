# Requirements — Conduit + MerchantRisk

Source: derived directly from `CLAUDE.build-manual.md` (the project's own
detailed phase/gate specification) — no additional domain research was run
since the spec is already implementation-ready.

## v1 Requirements

### Protocol (PROTOCOL)

- [ ] **PROTOCOL-01**: Sealed `BrokerMessage` interface exists with exactly 8 permitted record types (ProduceRequest, FetchRequest, OffsetCommitRequest, OffsetFetchRequest, JoinGroupRequest, HeartbeatRequest, LeaveGroupRequest, TopicCreateRequest)
- [ ] **PROTOCOL-02**: Every wire record validates its fields in a compact constructor (no setters, no invalid instances constructible)
- [ ] **PROTOCOL-03**: FrameDecoder/FrameEncoder round-trip all 8 message types byte-for-byte per the fixed frame layout (payload_length, message_type, correlation_id, payload)
- [ ] **PROTOCOL-04**: A corrupt frame (wrong payload_length) raises `IOException`, never returns null or silently truncates
- [ ] **PROTOCOL-05**: All socket reads use `DataInputStream.readFully()`, never a bare `read()`

### Log (LOG)

- [ ] **LOG-01**: `SegmentFile` appends via `FileChannel` and reads via `MappedByteBuffer` — never `FileOutputStream`/`Files.write()`/`RandomAccessFile` on the read path
- [ ] **LOG-02**: 10,000 sequentially-offset messages written and read back correctly by offset, including after closing and reopening the file in a new JVM-visible instance
- [ ] **LOG-03**: `PartitionLog` rolls to a new segment when the active segment is full, and reads spanning segment boundaries return correct data
- [ ] **LOG-04**: Sparse `.index` file records one `[offset, bytePosition]` entry per 1000 messages and supports floor lookup
- [ ] **LOG-05**: `LogRetentionManager` deletes segments older than the configured retention threshold without corrupting the active segment
- [ ] **LOG-06**: `SegmentFile.append()` loops on `FileChannel.write()` until the buffer is fully drained

### Rate Limiting (RATELIMIT)

- [ ] **RATELIMIT-01**: `TokenBucketRateLimiter` packs token count and last-refill timestamp into a single `AtomicLong` (high 32 bits = tokens×1000, low 32 bits = timestamp ms) — never two separate atomics
- [ ] **RATELIMIT-02**: `tryAcquire()` is CAS-based and correct under concurrent load (20 threads racing on capacity=10 → exactly 10 succeed)
- [ ] **RATELIMIT-03**: Bucket refills correctly over time and caps at configured capacity even after long idle periods

### Broker (BROKER)

- [ ] **BROKER-01**: Accept loop uses `Executors.newVirtualThreadPerTaskExecutor()` exclusively — never a fixed or cached thread pool
- [ ] **BROKER-02**: `BrokerConnectionHandler` dispatches on `BrokerMessage` via an exhaustive pattern-matching switch — zero `instanceof` chains
- [ ] **BROKER-03**: Broker startup/shutdown lifecycle uses `StructuredTaskScope`, not manual `CompletableFuture` chaining
- [ ] **BROKER-04**: Single-node produce and fetch work correctly over a real TCP socket end-to-end
- [ ] **BROKER-05**: Produce/fetch requests are rate-limited; requests beyond capacity return `RateLimitedResponse` with non-zero `retryAfterMs`
- [ ] **BROKER-06**: `TopicManager` supports topic creation, partition-log lookup, and listing
- [ ] **BROKER-07**: `OffsetStore` persists consumer group offsets via RocksDB and survives restart

### Client SDK (CLIENT)

- [ ] **CLIENT-01**: `ConduitProducer` batches messages by `lingerMs`/`batchSizeBytes`, returns a `Future<Long>` offset per message, and retries `RateLimitedResponse` per `RetryPolicy` backoff
- [ ] **CLIENT-02**: `ConduitConsumer` joins a consumer group, fetches per-partition, sends periodic heartbeats on a background virtual thread, and commits offsets on `commitOffset()`
- [ ] **CLIENT-03**: A second consumer in the same group resumes from the last committed offset, not from the beginning

### Benchmarks (BENCH)

- [ ] **BENCH-01**: JMH throughput benchmark for produce (100B and 1KB payloads) runs without error
- [ ] **BENCH-02**: JMH latency benchmark for fetch runs without error and reports p99
- [ ] **BENCH-03**: Real benchmark numbers are committed to `benchmarks/results.txt` (produce throughput > 50,000 msg/sec floor)

### Rule Engine (RULES)

- [ ] **RULES-01**: Sealed `RuleCondition` interface permits exactly And/Or/Not/Field condition types
- [ ] **RULES-02**: `RuleEvaluator` dispatches on `RuleCondition` via an exhaustive pattern-matching switch — zero `instanceof`
- [ ] **RULES-03**: All 7 operators (GREATER_THAN, LESS_THAN, EQUALS, NOT_EQUALS, BETWEEN, IN, NOT_IN) evaluate correctly, including nested AND/OR/NOT trees
- [ ] **RULES-04**: `RuleLoader` parses `merchantrisk-rules.yml` into the `RuleCondition` tree and throws `InvalidRuleConfigException` on any malformed rule — never silently skips one
- [ ] **RULES-05**: `RuleLoader.reload()` picks up modified YAML rules without restarting the engine
- [ ] **RULES-06**: Rule thresholds are never hardcoded in Java — always sourced from YAML config

### Velocity Checking (VELOCITY)

- [ ] **VELOCITY-01**: `SlidingWindowVelocityChecker` uses a CAS-based `AtomicLong[]` circular buffer per key — never `synchronized`, never a `List.removeIf()` scan
- [ ] **VELOCITY-02**: Velocity key format is the deterministic `"{field1}:{value1}:{field2}:{value2}"` string, not a HashMap-ambiguous structure
- [ ] **VELOCITY-03**: Window expiry and max-count thresholds are correct at the boundary (Nth call not exceeded, N+1th exceeded) and under 10 concurrent threads on the same key

### Circuit Breaker (CIRCUIT)

- [ ] **CIRCUIT-01**: `MerchantCircuitBreaker` state is `AtomicReference<CircuitState>` with CAS-only transitions between CLOSED/OPEN/HALF_OPEN — never `synchronized`
- [ ] **CIRCUIT-02**: Circuit trips to OPEN when fraud rate strictly exceeds the configured threshold within the evaluation window, and only then
- [ ] **CIRCUIT-03**: OPEN → HALF_OPEN after the cooldown period; a clean probe transitions HALF_OPEN → CLOSED
- [ ] **CIRCUIT-04**: Under 50 concurrent threads all recording fraud simultaneously, exactly one CLOSED→OPEN transition fires (one `CircuitEvent`)
- [ ] **CIRCUIT-05**: Every state transition publishes a `CircuitEvent` record to Conduit topic `merchant.circuit.events`

### Risk Engine (ENGINE)

- [ ] **ENGINE-01**: `MerchantRiskEngine.evaluate()` wires rule evaluation, velocity checking, and circuit-breaker short-circuit (OPEN → immediate Block, no rule evaluation) into a single call path
- [ ] **ENGINE-02**: When both a FLAG rule and a BLOCK rule match, BLOCK wins (priority order respected)
- [ ] **ENGINE-03**: `evaluate()` p999 latency is < 200ms under 100 concurrent virtual-thread callers (hard SLA, JMH-benchmarked)
- [ ] **ENGINE-04**: Invalid input (e.g. null/blank merchantId) raises `IllegalArgumentException` from the record's compact constructor, never an NPE inside engine logic
- [ ] **ENGINE-05**: `merchantrisk-core` has zero Spring dependency — embeddable without a Spring context

### Conduit Integration (INTEGRATION)

- [ ] **INTEGRATION-01**: Every `RiskDecision` publishes asynchronously to `merchant.risk.decisions` without blocking the `evaluate()` call path
- [ ] **INTEGRATION-02**: Every `CircuitEvent` publishes asynchronously to `merchant.circuit.events` without blocking the caller
- [ ] **INTEGRATION-03**: Failed publishes are logged, never thrown back to the caller and never silently dropped

### Spring Demo (SPRING)

- [ ] **SPRING-01**: `mvn spring-boot:run -pl merchantrisk-spring` starts a working REST server on port 8090
- [ ] **SPRING-02**: `POST /evaluate` accepts `TransactionRequest` JSON and returns the correct `RiskDecision` JSON (type/reason/ruleId/evaluationMs) for known rule-triggering inputs

### Documentation & Ops (DOCS)

- [ ] **DOCS-01**: Project is cloneable and runnable in exactly 3 commands (clone, package, docker-compose up)
- [ ] **DOCS-02**: README includes real benchmark numbers (from `benchmarks/results.txt`), a Java 21 feature table, and a design-decisions section
- [ ] **DOCS-03**: Prometheus metrics are exposed per the defined metric names for the broker, MerchantRisk engine, and RingWatch

## v2 Requirements (deferred)

- [ ] **RAFT-01**: `RaftLiteNode` leader election via `AtomicReference<RaftState>` CAS, no `synchronized` on state
- [ ] **RAFT-02**: Election completes within 300ms and no message loss occurs when the leader is killed in a 3-node Docker Compose cluster
- [ ] **CLUSTER-01**: ISR shrink/restore based on `replica.lag.time.max.ms`, logged on every shrink
- [ ] **CLUSTER-02**: `DurabilityLevel` enum (LEADER/QUORUM/FSYNC) is config-driven; `fsync` only fires on FSYNC
- [ ] **CLUSTER-03**: Split-brain step-down — `ReplicationPipeline` detects a higher term in `AppendEntries` rejection and CASes LEADER→FOLLOWER immediately
- [ ] **RINGWATCH-01**: `SlidingWindowSCC` is iterative (explicit work-stack `Frame` record), never recursive DFS
- [ ] **RINGWATCH-02**: RingWatch never queries an external database — the transaction graph is built from Conduit events only
- [ ] **RINGWATCH-03**: Failed `fraud.alerts` publishes route to `fraud.alerts.dlq`, never silently dropped, never crash the consumer loop
- [ ] **MCP-01**: Hand-rolled JSON-RPC 2.0 MCP server exposes cluster health tools
- [ ] **MCP-02**: MCP input records validate in their compact constructor before tool logic runs — invalid inputs cannot be constructed

These are deferred behind the v1 single-node broker + MerchantRisk engine
story, per Core Value in PROJECT.md — Raft/cluster/RingWatch/MCP are
additive and should not be claimed in interviews until their gates
(C8 for Raft in particular) actually pass.

## Out of Scope

- Netty, Kafka, or any messaging framework — the entire point of the project is building the broker from scratch
- Spring dependency inside `merchantrisk-core` — confined to `merchantrisk-spring` so the core stays embeddable
- Personalized investment/financial advice features — this is a risk-scoring engine, not an advisory product
- Any dependency outside the approved list in CLAUDE.md without explicit sign-off

## Traceability

| Requirement | Phase | Status |
|-------------|-------|--------|
| PROTOCOL-01 | Phase 1 | Pending |
| PROTOCOL-02 | Phase 1 | Pending |
| PROTOCOL-03 | Phase 1 | Pending |
| PROTOCOL-04 | Phase 1 | Pending |
| PROTOCOL-05 | Phase 1 | Pending |
| LOG-01 | Phase 2 | Pending |
| LOG-02 | Phase 2 | Pending |
| LOG-06 | Phase 2 | Pending |
| LOG-03 | Phase 3 | Pending |
| LOG-04 | Phase 3 | Pending |
| LOG-05 | Phase 3 | Pending |
| RATELIMIT-01 | Phase 4 | Pending |
| RATELIMIT-02 | Phase 4 | Pending |
| RATELIMIT-03 | Phase 4 | Pending |
| BROKER-01 | Phase 5 | Pending |
| BROKER-02 | Phase 5 | Pending |
| BROKER-03 | Phase 5 | Pending |
| BROKER-04 | Phase 5 | Pending |
| BROKER-05 | Phase 5 | Pending |
| BROKER-06 | Phase 5 | Pending |
| BROKER-07 | Phase 5 | Pending |
| CLIENT-01 | Phase 6 | Pending |
| CLIENT-02 | Phase 6 | Pending |
| CLIENT-03 | Phase 6 | Pending |
| BENCH-01 | Phase 7 | Pending |
| BENCH-02 | Phase 7 | Pending |
| BENCH-03 | Phase 7 | Pending |
| RULES-01 | Phase 8 | Pending |
| RULES-02 | Phase 8 | Pending |
| RULES-03 | Phase 8 | Pending |
| RULES-04 | Phase 9 | Pending |
| RULES-05 | Phase 9 | Pending |
| RULES-06 | Phase 9 | Pending |
| VELOCITY-01 | Phase 10 | Pending |
| VELOCITY-02 | Phase 10 | Pending |
| VELOCITY-03 | Phase 10 | Pending |
| CIRCUIT-01 | Phase 11 | Pending |
| CIRCUIT-02 | Phase 11 | Pending |
| CIRCUIT-03 | Phase 11 | Pending |
| CIRCUIT-04 | Phase 11 | Pending |
| CIRCUIT-05 | Phase 11 | Pending |
| ENGINE-01 | Phase 12 | Pending |
| ENGINE-02 | Phase 12 | Pending |
| ENGINE-03 | Phase 12 | Pending |
| ENGINE-04 | Phase 12 | Pending |
| ENGINE-05 | Phase 12 | Pending |
| INTEGRATION-01 | Phase 13 | Pending |
| INTEGRATION-02 | Phase 13 | Pending |
| INTEGRATION-03 | Phase 13 | Pending |
| SPRING-01 | Phase 14 | Pending |
| SPRING-02 | Phase 14 | Pending |
| DOCS-01 | Phase 15 | Pending |
| DOCS-02 | Phase 15 | Pending |
| DOCS-03 | Phase 15 (broker/MerchantRisk portion); completed by Phase 18 (RingWatch portion) | Pending |
| RAFT-01 | Phase 16 | Pending |
| RAFT-02 | Phase 16 | Pending |
| CLUSTER-01 | Phase 17 | Pending |
| CLUSTER-02 | Phase 17 | Pending |
| CLUSTER-03 | Phase 17 | Pending |
| RINGWATCH-01 | Phase 18 | Pending |
| RINGWATCH-02 | Phase 18 | Pending |
| RINGWATCH-03 | Phase 18 | Pending |
| MCP-01 | Phase 19 | Pending |
| MCP-02 | Phase 19 | Pending |

**Coverage:** 54/54 v1 requirements mapped (Phases 1-15) + 10/10 v2 requirements mapped (Phases 16-19) = 64/64 total, no orphans. DOCS-03's RingWatch metric surface is completed by Phase 18; its primary traceability phase is 15.
