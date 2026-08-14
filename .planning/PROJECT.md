# Conduit + MerchantRisk

## What This Is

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

## Core Value

A single-node Conduit broker with real TCP wire protocol, memory-mapped
durable log storage, and a MerchantRisk engine meeting its p999 < 200ms SLA —
fully benchmarked, fully tested, fully explainable — must work. Raft/cluster
features are additive; the single-node story is what has to be bulletproof.

## Requirements

### Validated

(None yet — ship to validate)

### Active

- [ ] Binary TCP wire protocol: 8 sealed BrokerMessage types, frame encode/decode, round-trips correctly, corrupt frames raise IOException
- [ ] SegmentFile: FileChannel + MappedByteBuffer append-only log, survives JVM restart, byte-exact on-disk format
- [ ] PartitionLog: multi-segment log with sparse offset index, correct reads across segment boundaries, retention-based deletion
- [ ] TokenBucketRateLimiter: packed single-AtomicLong token+timestamp, CAS tryAcquire(), no TOCTOU window
- [ ] Broker: virtual-thread-per-connection accept loop, StructuredTaskScope lifecycle, exhaustive pattern-matching dispatch on BrokerMessage, rate limiting on produce/fetch
- [ ] ConduitProducer/ConduitConsumer client SDK: batching producer, consumer-group-aware consumer with heartbeats and offset commit
- [ ] JMH benchmarks for produce/fetch, real numbers committed to benchmarks/results.txt
- [ ] MerchantRisk rule engine: sealed RuleCondition tree (And/Or/Not/Field), exhaustive pattern-matching RuleEvaluator, YAML DSL loader with hot reload()
- [ ] SlidingWindowVelocityChecker: lock-free CAS circular buffer keyed by deterministic field-tuple string, per-key sliding window
- [ ] MerchantCircuitBreaker: AtomicReference<CircuitState> CAS state machine (CLOSED/OPEN/HALF_OPEN), publishes CircuitEvent on every transition
- [ ] MerchantRiskEngine: public evaluate() API wiring rules+velocity+circuit breaker, p999 < 200ms under concurrent virtual-thread load, async non-blocking publish of every RiskDecision
- [ ] Conduit integration: RiskDecision → merchant.risk.decisions, CircuitEvent → merchant.circuit.events, both published async off the evaluate() hot path
- [ ] Spring Boot demo app: POST /evaluate REST endpoint over MerchantRiskEngine, runnable via mvn spring-boot:run
- [ ] README + docker-compose: project cloneable and runnable in exactly 3 commands, benchmark numbers and Java 21 design-decision table included
- [ ] Raft-lite leader election: AtomicReference<RaftState> CAS, election completes < 300ms in 3-node Docker Compose cluster, no message loss on leader kill
- [ ] ISR replication tracking with configurable DurabilityLevel (LEADER/QUORUM/FSYNC)
- [ ] RingWatch: iterative (non-recursive) Tarjan's SCC over a bounded transaction-time window, detects fraud rings, publishes FraudRingDetectedEvent, failed publishes route to fraud.alerts.dlq (never silently dropped)
- [ ] MCP server: hand-rolled JSON-RPC 2.0 exposing cluster health tools, input records validate in compact constructor before tool logic runs
- [ ] Prometheus metrics exposed on /metrics for broker, MerchantRisk engine, and RingWatch per the defined metric names

### Out of Scope

- Netty, Kafka, or any messaging framework — the entire point is building the broker from scratch — excluded permanently, not deferred
- Spring dependency inside merchantrisk-core — Spring is confined to merchantrisk-spring so the rule engine stays embeddable without a Spring context
- Personalized investment/financial advice features — this is a risk-scoring engine, not an advisory product
- Claiming Raft/replication (C7-C9) in interviews or resume bullets until the C8 gate passes with a real 3-node Docker Compose run — premature claims undermine the "every decision defensible" goal

## Context

- Solo portfolio project targeting SDE interview placements — every non-trivial class needs a `WHY [pattern]` / `WHY NOT [alternative]` comment block, since these comments double as interview rehearsal material
- Strict Java 21 feature usage is graded, not incidental: virtual threads (never fixed/cached pools), sealed interfaces + exhaustive pattern-matching switches (zero instanceof chains), records with compact-constructor validation, AtomicReference/AtomicLong CAS on all hot-path state (never synchronized), StructuredTaskScope for broker lifecycle
- Full byte-level wire protocol and on-disk segment format are already fixed (see CLAUDE.md / CLAUDE.build-manual.md) — not open design questions, just implementation
- Fixed Conduit topic contract: merchant.transactions, merchant.risk.decisions, merchant.circuit.events, fraud.alerts, fraud.alerts.dlq — names are load-bearing integration points, do not rename
- Build must proceed in strict phase order (C1→C2→C3→C4→C5→C6, then M1→M8, then C7→C12) with a passing test gate before advancing — never skip ahead
- Approved dependency list is closed: rocksdbjni, prometheus simpleclient(+httpserver), jackson-databind, snakeyaml, junit-jupiter, testcontainers, jqwik, assertj, jmh, spring-boot-starter-web (spring module only). Anything else requires asking first.

## Constraints

- **Tech stack**: Java 21 only, Maven multi-module — no substituting frameworks for hand-rolled components (this is the entire premise of the portfolio project)
- **Performance**: MerchantRiskEngine.evaluate() p999 < 200ms is a hard SLA, benchmarked under 100 concurrent virtual-thread callers — not negotiable
- **Correctness discipline**: no TODO stubs, no vibecoding — every class implemented fully and explainable line-by-line before moving to the next
- **Compile/test discipline**: every commit must compile and pass its module's tests; no WIP commits that leave the build broken
- **Dependency governance**: only the approved dependency list in CLAUDE.md; new dependencies require explicit sign-off

## Key Decisions

| Decision | Rationale | Outcome |
|----------|-----------|---------|
| Virtual threads over NIO selectors for the broker accept loop | Blocking-style code with non-blocking-style scalability; avoids selector event-loop complexity | — Pending |
| Sealed interfaces + exhaustive pattern matching for BrokerMessage/RuleCondition/RiskDecision | Compiler-enforced exhaustiveness catches missed cases at compile time instead of runtime | — Pending |
| MappedByteBuffer for segment log reads, looped FileChannel.write() for writes | Zero-copy reads via OS page cache; partial writes are legal on channels so writes must loop | — Pending |
| Token bucket packed into a single AtomicLong (tokens + timestamp) | Two separate atomics would open a TOCTOU window between refill check and token read | — Pending |
| Iterative (work-stack) Tarjan's SCC in RingWatch, never recursive | Recursive DFS risks StackOverflowError on dense fraud-graph neighborhoods — unacceptable in a detection hot path | — Pending |
| YAML DSL for MerchantRisk rules with hot reload() | Rules are operational data merchants/ops need to tune without a redeploy | — Pending |
| GSD phase granularity: fine, parallel execution, research+plan-check+verifier all on | Spec is already fully detailed (CLAUDE.build-manual.md); fine granularity + full verification loop keeps each GSD phase's gate tight and matches the source doc's strict gate-before-next-phase discipline | — Pending |

## Evolution

This document evolves at phase transitions and milestone boundaries.

**After each phase transition** (via `/gsd-transition`):
1. Requirements invalidated? → Move to Out of Scope with reason
2. Requirements validated? → Move to Validated with phase reference
3. New requirements emerged? → Add to Active
4. Decisions to log? → Add to Key Decisions
5. "What This Is" still accurate? → Update if drifted

**After each milestone** (via `/gsd:complete-milestone`):
1. Full review of all sections
2. Core Value check — still the right priority?
3. Audit Out of Scope — reasons still valid?
4. Update Context with current state

---
*Last updated: 2026-08-15 after initialization*
