# Conduit

A payment risk platform built entirely in Java 21 — a distributed message broker
from scratch, paired with an embeddable fraud-detection rule engine, that
detects fraud rings in real time.

## Architecture

```
                         ┌─────────────────────────────────────────┐
                         │              Conduit Cluster             │
                         │  ┌──────────┐ ┌──────────┐ ┌──────────┐  │
                         │  │broker-1  │ │broker-2  │ │broker-3  │  │
                         │  │(leader)  │◄┤(follower)│◄┤(follower)│  │
                         │  └────┬─────┘ └──────────┘ └──────────┘  │
                         │       Raft-lite election + ISR replication│
                         └───────┬───────────────────────────────────┘
                                 │ binary TCP protocol
              ┌──────────────────┼──────────────────┐
              │                  │                  │
     ┌────────▼────────┐ ┌───────▼────────┐ ┌───────▼────────┐
     │  MerchantRisk    │ │   RingWatch    │ │   MCP Server    │
     │  (rule engine)   │ │ (fraud rings)  │ │ (introspection) │
     │                  │ │                │ │                 │
     │ YAML DSL         │ │ subscribes:    │ │ JSON-RPC 2.0    │
     │  → RuleCondition │ │  merchant.     │ │ cluster health  │
     │ velocity checker │ │  transactions  │ │                 │
     │ circuit breaker  │ │ iterative      │ │                 │
     │                  │ │ Tarjan's SCC   │ │                 │
     └────────┬─────────┘ └───────┬────────┘ └─────────────────┘
              │ publishes             │ publishes
              ▼                       ▼
   merchant.risk.decisions      fraud.alerts
   merchant.circuit.events      fraud.alerts.dlq
```

## How to run

```bash
git clone https://github.com/shreyshringare/conduit-platform
cd conduit-platform && mvn clean package -DskipTests
docker-compose up
```

## Benchmarks

_Not yet run — commit `benchmarks/results.txt` after the C6 benchmark gate
passes, then replace this table with real numbers._

| Benchmark | Target | Actual |
|---|---|---|
| Single-node produce throughput | ~250k msg/sec (100B payload, LEADER durability) | TBD |
| Single-node fetch throughput | ~500k msg/sec (page-cached) | TBD |
| Produce p99 latency | < 2ms | TBD |
| Fetch p99 latency | < 2ms | TBD |
| `evaluate()` p99 | < 15ms | TBD |
| `evaluate()` p999 | < 200ms (hard SLA) | TBD |
| RingWatch SCC (10k-node graph) | < 5ms | TBD |
| Raft election | < 300ms | TBD |
| `tryAcquire()` overhead | < 1μs | TBD |

## Java 21 features

| Feature | Where used | Why |
|---|---|---|
| Virtual threads | `Broker.java` accept loop | One thread per connection at scale, no thread-pool tuning, no NIO selector complexity |
| Sealed interfaces | `BrokerMessage`, `RuleCondition`, `RiskDecision` | Exhaustive, compiler-checked dispatch — no `instanceof` chains, no missed cases |
| Records | All wire types, rule/decision types | Immutable data carriers with compact-constructor validation at construction time |
| Pattern matching switch | `BrokerConnectionHandler`, `RuleEvaluator` | Exhaustive dispatch on sealed types, enforced at compile time |
| `MappedByteBuffer` | `SegmentFile.java` | Zero-copy log reads via `FileChannel.map()`, relies on OS page cache |
| `AtomicReference` / CAS | `RaftLiteNode`, `MerchantCircuitBreaker` | Lock-free state transitions on the hot path, no `synchronized` contention |
| `StructuredTaskScope` | `Broker.java` startup/shutdown | Structured concurrency for lifecycle management instead of manual `CompletableFuture` chaining |

## Design decisions

**Virtual threads over NIO selectors.** A thread-per-connection model with
virtual threads gives blocking-style code with non-blocking-style scalability —
no selector event loop, no callback complexity, and JVM-scheduled parking on
blocking I/O.

**Sealed interfaces + exhaustive pattern matching.** `BrokerMessage` and
`RuleCondition` are closed type hierarchies. The compiler rejects any dispatch
switch that doesn't handle every permitted type — adding a new message type
without updating the dispatcher is a compile error, not a runtime bug.

**`MappedByteBuffer` for log reads.** Memory-mapping segment files lets reads
ride the OS page cache directly, avoiding a userspace copy on every fetch.
Writes still go through `FileChannel.write()` in a loop, since partial writes
are legal on sockets and channels.

**Token bucket rate limiter, single `AtomicLong`.** Token count and
last-refill timestamp are packed into one `AtomicLong` (high 32 bits = tokens
× 1000, low 32 bits = timestamp ms) so refill-and-check is a single CAS.
Two separate atomics would open a TOCTOU window between reading the timestamp
and reading the token count.

**YAML DSL for rules.** Risk rules are data, not code — merchants and ops
teams need hot-reloadable thresholds without a redeploy. `RuleLoader` parses
YAML into a sealed `RuleCondition` tree and supports `reload()` without
restarting the engine.

**Iterative Tarjan's SCC.** `SlidingWindowSCC` detects fraud rings via
strongly-connected-component analysis over a bounded transaction-time window.
It's implemented iteratively with an explicit work-stack `Frame` record —
recursive DFS risks `StackOverflowError` on dense graph neighborhoods, which
is unacceptable in a fraud-detection hot path.

## Project structure

```
conduit-platform/
├── conduit-core/          # broker, protocol, log, election, ratelimit, ringwatch, mcp
├── conduit-client/        # ConduitProducer, ConduitConsumer SDK
├── conduit-bench/         # JMH benchmarks
├── merchantrisk-core/     # rule engine, velocity, circuit breaker (no Spring dep)
├── merchantrisk-spring/   # Spring Boot demo app
└── pom.xml                # Maven multi-module parent
```

See [CLAUDE.md](CLAUDE.md) for full build constraints, wire protocol spec,
YAML DSL schema, and test gates.
