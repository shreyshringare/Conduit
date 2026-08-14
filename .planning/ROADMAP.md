# Roadmap: Conduit + MerchantRisk

## Overview

A single-node message broker (Conduit) and an embeddable fraud rule engine
(MerchantRisk) are built in strict horizontal-layer order, exactly as
specified in `CLAUDE.build-manual.md`: wire protocol first, then durable
log storage, then rate limiting, then the broker itself, then the client
SDK, then benchmarks — each gated by a passing test suite before the next
layer starts. Once the single-node Conduit broker is bulletproof, the
MerchantRisk rule engine is built the same way: rule types, YAML loader,
velocity checker, circuit breaker, the engine that wires them together
under a p999 < 200ms SLA, Conduit integration, a Spring Boot demo, and
finally README + docker-compose so the whole thing is cloneable and
runnable in 3 commands. A third wave — Raft-lite leader election, ISR
replication, RingWatch fraud-ring detection, and a hand-rolled MCP
server — is additive on top of this proven single-node foundation and is
explicitly deferred (v2) per PROJECT.md's Core Value.

## Phases

**Phase Numbering:**
- Integer phases (1, 2, 3): Planned milestone work
- Decimal phases (2.1, 2.2): Urgent insertions (marked with INSERTED)

Decimal phases appear between their surrounding integers in numeric order.

- [ ] **Phase 1: Protocol Layer** - Sealed BrokerMessage wire types with validated compact constructors and byte-exact frame encode/decode
- [ ] **Phase 2: Segment File Storage** - Append-only log segment via FileChannel + MappedByteBuffer, durable across JVM restart
- [ ] **Phase 3: Partition Log + Index** - Multi-segment log with sparse offset index and retention-based deletion
- [ ] **Phase 4: Rate Limiter** - CAS-based token bucket packed into a single AtomicLong, correct under concurrency
- [ ] **Phase 5: Broker + Connection Handler** - Virtual-thread-per-connection broker serving produce/fetch over real TCP with rate limiting
- [ ] **Phase 6: Client SDK** - ConduitProducer/ConduitConsumer hiding the wire protocol with consumer-group offset resume
- [ ] **Phase 7: JMH Benchmarks** - Real produce/fetch throughput and latency numbers committed to the repo
- [ ] **Phase 8: Rule Engine Types** - Sealed RuleCondition tree with exhaustive pattern-matching evaluator and all 7 operators
- [ ] **Phase 9: YAML Rule Loader** - Rules externalized to YAML with hot reload() and no hardcoded thresholds
- [ ] **Phase 10: Velocity Checker** - Lock-free CAS circular-buffer sliding-window velocity checks
- [ ] **Phase 11: Circuit Breaker** - Per-merchant AtomicReference CAS state machine with exactly-once trip under concurrency
- [ ] **Phase 12: MerchantRiskEngine** - Rules + velocity + circuit breaker wired into evaluate() meeting the p999 < 200ms SLA
- [ ] **Phase 13: Conduit Integration** - RiskDecision/CircuitEvent publish asynchronously off the evaluate() hot path
- [ ] **Phase 14: Spring Boot Demo** - POST /evaluate REST endpoint runnable via mvn spring-boot:run
- [ ] **Phase 15: README + Docker Compose** - Project cloneable and runnable in exactly 3 commands with real benchmark numbers documented
- [ ] **Phase 16: Raft-Lite Leader Election** - AtomicReference CAS leader election, <300ms in a 3-node cluster, no message loss on leader kill
- [ ] **Phase 17: Cluster Replication (ISR + Durability)** - Configurable durability levels and split-brain step-down on stale leader term
- [ ] **Phase 18: RingWatch Fraud Ring Detection** - Iterative Tarjan's SCC over the live transaction stream with DLQ-backed publish safety
- [ ] **Phase 19: MCP Server** - Hand-rolled JSON-RPC 2.0 server exposing cluster health tools with validated inputs

## Phase Details

### Phase 1: Protocol Layer
**Goal**: The binary TCP wire protocol is fully defined and every message type round-trips correctly, with corrupt frames failing loudly instead of silently.
**Depends on**: Nothing (first phase)
**Requirements**: PROTOCOL-01, PROTOCOL-02, PROTOCOL-03, PROTOCOL-04, PROTOCOL-05
**Success Criteria** (what must be TRUE):
  1. FrameCodecTest passes for all 8 BrokerMessage types — each encodes and decodes byte-for-byte identical to the original
  2. Every wire record rejects invalid construction (blank topic, negative partition, empty payload, etc.) via its compact constructor — no invalid instance is constructible
  3. A corrupt frame (mismatched payload_length) raises IOException, never returns null and never silently truncates
  4. All socket reads use DataInputStream.readFully() — no bare read() calls anywhere in the decode path
**Plans**: TBD

### Phase 2: Segment File Storage
**Goal**: Messages are durably appended to and read from an on-disk log segment using memory-mapped I/O, surviving a JVM restart.
**Depends on**: Phase 1
**Requirements**: LOG-01, LOG-02, LOG-06
**Success Criteria** (what must be TRUE):
  1. SegmentFileTest passes: 10,000 sequentially-offset messages are written and read back correctly by offset
  2. Closing the segment file and reopening it as a new SegmentFile instance still returns correct data at offset 0 and offset 9999
  3. append() loops on FileChannel.write() until the buffer is fully drained — no partial-write bug under test
  4. Reads use MappedByteBuffer exclusively — no FileOutputStream, Files.write(), or RandomAccessFile appears on the read path
**Plans**: TBD

### Phase 3: Partition Log + Index
**Goal**: A partition's log spans multiple segments transparently, with a sparse index enabling fast offset lookup and safe retention-based cleanup.
**Depends on**: Phase 2
**Requirements**: LOG-03, LOG-04, LOG-05
**Success Criteria** (what must be TRUE):
  1. PartitionLogTest passes: writing enough messages creates at least 3 segment files on disk, and reads from segments 1, 2, and 3 all return correct data
  2. The sparse .index file records one [offset, bytePosition] entry per 1000 messages and floor lookup correctly resolves any offset
  3. LogRetentionManager deletes segments older than the configured retention threshold without corrupting the active segment
**Plans**: TBD

### Phase 4: Rate Limiter
**Goal**: Produce/fetch traffic can be throttled correctly and safely under concurrent load using a single packed atomic, with no TOCTOU window.
**Depends on**: Phase 3
**Requirements**: RATELIMIT-01, RATELIMIT-02, RATELIMIT-03
**Success Criteria** (what must be TRUE):
  1. TokenBucketRateLimiterTest passes: capacity=5 allows exactly 5 calls before the 6th fails, and the bucket refills correctly over time while capping at configured capacity even after long idle periods
  2. Token count and last-refill timestamp are packed into a single AtomicLong (high 32 bits = tokens×1000, low 32 bits = timestamp ms) — never two separate atomics
  3. Under 20 threads racing tryAcquire() simultaneously on capacity=10, exactly 10 calls return true
**Plans**: TBD

### Phase 5: Broker + Connection Handler
**Goal**: A single-node broker accepts real TCP connections and correctly serves produce/fetch end-to-end, with rate limiting and topic/offset management in place.
**Depends on**: Phase 4
**Requirements**: BROKER-01, BROKER-02, BROKER-03, BROKER-04, BROKER-05, BROKER-06, BROKER-07
**Success Criteria** (what must be TRUE):
  1. SingleNodeIT passes: a raw socket client sends a ProduceRequest and receives a correct ProduceResponse (offset 0), then a FetchRequest returns the same payload back
  2. The accept loop runs exclusively on Executors.newVirtualThreadPerTaskExecutor() and broker startup/shutdown uses StructuredTaskScope, never manual CompletableFuture chaining
  3. BrokerConnectionHandler dispatches on BrokerMessage via an exhaustive pattern-matching switch with zero instanceof chains
  4. Sending 10 rapid ProduceRequests against a rate limiter capacity=3 results in at least 7 RateLimitedResponse replies, each with non-zero retryAfterMs
  5. TopicManager supports topic creation, partition-log lookup, and listing; OffsetStore persists consumer group offsets via RocksDB and survives a restart
**Plans**: TBD

### Phase 6: Client SDK
**Goal**: Application code can produce and consume messages without touching the wire protocol directly, including correct consumer-group offset resume.
**Depends on**: Phase 5
**Requirements**: CLIENT-01, CLIENT-02, CLIENT-03
**Success Criteria** (what must be TRUE):
  1. ClientSDKIT passes: ConduitProducer sends 100 messages, ConduitConsumer in a group receives all 100 in order via poll(), and commitOffset() succeeds
  2. A second consumer joining the same group resumes from the last committed offset (100), not from the beginning
  3. ConduitProducer batches messages by lingerMs/batchSizeBytes and retries RateLimitedResponse per RetryPolicy backoff
  4. ConduitConsumer sends periodic heartbeats on a background virtual thread while polling
**Plans**: TBD

### Phase 7: JMH Benchmarks
**Goal**: Real, reproducible throughput and latency numbers for produce/fetch exist and are committed to the repo.
**Depends on**: Phase 6
**Requirements**: BENCH-01, BENCH-02, BENCH-03
**Success Criteria** (what must be TRUE):
  1. JMH throughput benchmark for produce (100B and 1KB payloads) runs without error
  2. JMH latency benchmark for fetch runs without error and reports p99
  3. benchmarks/results.txt exists, is committed, and shows produce throughput above the 50,000 msg/sec floor
**Plans**: TBD

### Phase 8: Rule Engine Types
**Goal**: Fraud rules can be expressed as a composable, sealed condition tree that evaluates correctly with zero instanceof chains.
**Depends on**: Phase 7
**Requirements**: RULES-01, RULES-02, RULES-03
**Success Criteria** (what must be TRUE):
  1. RuleEvaluatorTest passes: nested AND/OR/NOT trees and all 7 operators (GREATER_THAN, LESS_THAN, EQUALS, NOT_EQUALS, BETWEEN, IN, NOT_IN) evaluate correctly against known inputs
  2. RuleEvaluator dispatches on RuleCondition via an exhaustive pattern-matching switch with zero instanceof chains
  3. The sealed RuleCondition interface permits exactly And/Or/Not/Field, enforced at compile time
**Plans**: TBD

### Phase 9: YAML Rule Loader
**Goal**: Rule and velocity thresholds live in operator-editable YAML, never hardcoded in Java, and can be hot-reloaded without a restart.
**Depends on**: Phase 8
**Requirements**: RULES-04, RULES-05, RULES-06
**Success Criteria** (what must be TRUE):
  1. RuleLoaderTest passes: the sample merchantrisk-rules.yml loads 3 rules and 2 velocity rules correctly, plus circuit breaker config (threshold=0.10, window=100, cooldown=300)
  2. Malformed YAML (missing a required field) throws InvalidRuleConfigException — never silently skips the bad rule
  3. reload() picks up modified YAML rules without restarting the engine
  4. No rule threshold is hardcoded in Java source — all sourced from YAML
**Plans**: TBD

### Phase 10: Velocity Checker
**Goal**: Per-key transaction velocity is tracked correctly and safely under concurrency without locks or scans.
**Depends on**: Phase 9
**Requirements**: VELOCITY-01, VELOCITY-02, VELOCITY-03
**Success Criteria** (what must be TRUE):
  1. VelocityCheckerTest passes: the Nth call within max-count does not exceed, the N+1th call does — correct at the exact boundary
  2. Window expiry correctly resets the count once the configured window elapses
  3. The velocity key is the deterministic "{field1}:{value1}:{field2}:{value2}" string, and different keys never affect each other's counts
  4. Under 10 concurrent threads hammering the same key, no exception is thrown and the recorded count is correct
**Plans**: TBD

### Phase 11: Circuit Breaker
**Goal**: A per-merchant circuit breaker trips, cools down, and recovers correctly, with exactly one trip event even under a concurrent stampede.
**Depends on**: Phase 10
**Requirements**: CIRCUIT-01, CIRCUIT-02, CIRCUIT-03, CIRCUIT-04, CIRCUIT-05
**Success Criteria** (what must be TRUE):
  1. CircuitBreakerTest passes: the circuit trips to OPEN only when the fraud rate strictly exceeds the configured threshold within the evaluation window, and only then
  2. OPEN transitions to HALF_OPEN after the cooldown period, and a clean probe transitions HALF_OPEN back to CLOSED
  3. Under 50 concurrent threads all recording fraud simultaneously, exactly one CLOSED→OPEN transition fires (one CircuitEvent)
  4. Circuit state is AtomicReference<CircuitState> with CAS-only transitions — never synchronized
  5. Every state transition publishes a CircuitEvent record
**Plans**: TBD

### Phase 12: MerchantRiskEngine
**Goal**: The public evaluate() API wires rules, velocity, and circuit-breaker short-circuit into one call path that meets the hard p999 SLA.
**Depends on**: Phase 11
**Requirements**: ENGINE-01, ENGINE-02, ENGINE-03, ENGINE-04, ENGINE-05
**Success Criteria** (what must be TRUE):
  1. evaluate() returns Allow/Flag/Block correctly for known inputs matching the sample rules
  2. p999 latency across 10,000 calls under 100 concurrent virtual-thread callers is under 200ms
  3. A circuit in OPEN state short-circuits to Block immediately, without rule evaluation running
  4. When both a FLAG rule and a BLOCK rule match the same transaction, BLOCK wins (priority order respected)
  5. Null/blank merchantId raises IllegalArgumentException from the record's compact constructor (never an NPE inside engine logic), and merchantrisk-core has zero Spring dependency
**Plans**: TBD

### Phase 13: Conduit Integration
**Goal**: Every risk decision and circuit event reaches Conduit asynchronously without ever slowing down or breaking the evaluate() caller.
**Depends on**: Phase 12
**Requirements**: INTEGRATION-01, INTEGRATION-02, INTEGRATION-03
**Success Criteria** (what must be TRUE):
  1. MerchantRiskConduitIT passes: calling evaluate() with a FLAG-triggering input produces a RiskDecision.Flag record consumable from merchant.risk.decisions within 2 seconds
  2. Tripping the circuit breaker produces a CircuitEvent consumable from merchant.circuit.events
  3. Publishing to Conduit never blocks the evaluate() call path (verified async/virtual-thread behavior)
  4. A failed publish is logged, never thrown back to the caller, and never silently dropped
**Plans**: TBD

### Phase 14: Spring Boot Demo
**Goal**: The MerchantRisk engine is reachable over a real HTTP endpoint for live demoing.
**Depends on**: Phase 13
**Requirements**: SPRING-01, SPRING-02
**Success Criteria** (what must be TRUE):
  1. `mvn spring-boot:run -pl merchantrisk-spring` starts a working REST server on port 8090
  2. POST /evaluate with a known rule-triggering TransactionRequest JSON returns the correct RiskDecision JSON (type/reason/ruleId/evaluationMs), verified via curl
**Plans**: TBD
**UI hint**: yes

### Phase 15: README + Docker Compose
**Goal**: Anyone can clone, build, and run the whole project in exactly 3 commands, with the engineering story (benchmarks, design decisions) documented.
**Depends on**: Phase 14
**Requirements**: DOCS-01, DOCS-02, DOCS-03
**Success Criteria** (what must be TRUE):
  1. From a fresh clone, exactly 3 commands (clone, package, docker-compose up) bring the system up with no errors
  2. README includes real benchmark numbers pulled from benchmarks/results.txt, a Java 21 feature table, and a design-decisions section
  3. The /metrics endpoint exposes the defined Prometheus metric names for the broker and the MerchantRisk engine (the RingWatch portion of this metric surface completes in Phase 18, once RingWatch exists)
**Plans**: TBD

### Phase 16: Raft-Lite Leader Election
**Goal**: A Conduit cluster can elect a leader quickly and safely, and survives a leader failing without losing messages.
**Depends on**: Phase 15
**Requirements**: RAFT-01, RAFT-02
**Success Criteria** (what must be TRUE):
  1. In a 3-node Docker Compose cluster, leader election completes in under 300ms
  2. Killing the leader mid-cluster results in no message loss after a new leader is elected
  3. RaftState transitions happen only via AtomicReference<RaftState> CAS — never synchronized on state
**Plans**: TBD

### Phase 17: Cluster Replication (ISR + Durability)
**Goal**: Replication is observably safe — durability is configurable per-write and a stale leader steps down the instant it sees a higher term.
**Depends on**: Phase 16
**Requirements**: CLUSTER-01, CLUSTER-02, CLUSTER-03
**Success Criteria** (what must be TRUE):
  1. ISR shrinks when a replica's lag exceeds replica.lag.time.max.ms and every shrink is logged
  2. DurabilityLevel (LEADER/QUORUM/FSYNC) is config-driven, and fsync only fires when FSYNC is configured
  3. ReplicationPipeline detects a higher term in an AppendEntries rejection and CASes LEADER→FOLLOWER immediately
**Plans**: TBD

### Phase 18: RingWatch Fraud Ring Detection
**Goal**: Fraud rings are detected in near-real-time from the live transaction stream, safely and without risk of stack overflow or silent data loss.
**Depends on**: Phase 17
**Requirements**: RINGWATCH-01, RINGWATCH-02, RINGWATCH-03
**Success Criteria** (what must be TRUE):
  1. SCCCorrectnessTest passes: SlidingWindowSCC is iterative (explicit work-stack Frame record), never recursive DFS, and correctly detects known fraud-ring structures
  2. RingWatch builds its transaction graph exclusively from Conduit events — no external database queries
  3. A failed fraud.alerts publish routes to fraud.alerts.dlq, is never silently dropped, and never crashes the consumer loop
  4. Detected rings publish a FraudRingDetectedEvent, and RingWatch's Prometheus metrics appear on /metrics per the defined names, completing the DOCS-03 metric surface from Phase 15
**Plans**: TBD

### Phase 19: MCP Server
**Goal**: Cluster health is queryable by external tooling through a standard, hand-rolled JSON-RPC interface.
**Depends on**: Phase 18
**Requirements**: MCP-01, MCP-02
**Success Criteria** (what must be TRUE):
  1. A hand-rolled JSON-RPC 2.0 MCP server exposes cluster health tools and responds correctly to tool calls
  2. MCP input records validate in their compact constructor before tool logic runs — invalid inputs cannot be constructed
**Plans**: TBD

## Progress

**Execution Order:**
Phases execute in numeric order: 1 → 2 → 3 → ... → 19

| Phase | Plans Complete | Status | Completed |
|-------|----------------|--------|-----------|
| 1. Protocol Layer | 0/TBD | Not started | - |
| 2. Segment File Storage | 0/TBD | Not started | - |
| 3. Partition Log + Index | 0/TBD | Not started | - |
| 4. Rate Limiter | 0/TBD | Not started | - |
| 5. Broker + Connection Handler | 0/TBD | Not started | - |
| 6. Client SDK | 0/TBD | Not started | - |
| 7. JMH Benchmarks | 0/TBD | Not started | - |
| 8. Rule Engine Types | 0/TBD | Not started | - |
| 9. YAML Rule Loader | 0/TBD | Not started | - |
| 10. Velocity Checker | 0/TBD | Not started | - |
| 11. Circuit Breaker | 0/TBD | Not started | - |
| 12. MerchantRiskEngine | 0/TBD | Not started | - |
| 13. Conduit Integration | 0/TBD | Not started | - |
| 14. Spring Boot Demo | 0/TBD | Not started | - |
| 15. README + Docker Compose | 0/TBD | Not started | - |
| 16. Raft-Lite Leader Election | 0/TBD | Not started | - |
| 17. Cluster Replication (ISR + Durability) | 0/TBD | Not started | - |
| 18. RingWatch Fraud Ring Detection | 0/TBD | Not started | - |
| 19. MCP Server | 0/TBD | Not started | - |
