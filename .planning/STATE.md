# Project State

## Project Reference

See: .planning/PROJECT.md (updated 2026-08-15)

**Core value:** A single-node Conduit broker with real TCP wire protocol, memory-mapped durable log storage, and a MerchantRisk engine meeting its p999 < 200ms SLA — fully benchmarked, fully tested, fully explainable — must work. Raft/cluster features are additive.
**Current focus:** Phase 4 — Rate Limiter

## Current Position

Phase: 4 of 19 (Rate Limiter)
Plan: complete (executed via superpowers plan docs/superpowers/plans/2026-08-16-partition-log.md for C3)
Status: Phases C2 and C3 executed; starting C4
Last activity: 2026-08-16 — Phase C2: SegmentFile 7/7, Phase C3: PartitionLog 6/6 (SparseOffsetIndex+PartitionLog+LogRetentionManager). Cumulative: 13/13, reactor compile green. Commits: c68bdc6, 210e01b, a9cf89c.

Progress: [███░░░░░░░] 15% (3/19 phases)

## Performance Metrics

**Velocity:**
- Total plans completed: 0
- Average duration: - min
- Total execution time: 0 hours

**By Phase:**

| Phase | Plans | Total | Avg/Plan |
|-------|-------|-------|----------|
| - | - | - | - |

**Recent Trend:**
- Last 5 plans: none yet
- Trend: -

*Updated after each plan completion*

## Accumulated Context

### Decisions

Decisions are logged in PROJECT.md Key Decisions table.
Recent decisions affecting current work:

- Roadmap: build order follows CLAUDE.build-manual.md exactly — horizontal layers (C1-C7 broker, M1-M8 MerchantRisk), never MVP vertical slices, per explicit user choice
- Roadmap: v2 requirements (RAFT-*, CLUSTER-*, RINGWATCH-*, MCP-*) mapped to Phases 16-19 as a third wave, additive on top of the single-node v1 foundation
- Roadmap: DOCS-03 (Prometheus metrics for broker, MerchantRisk, RingWatch) is owned by Phase 15 for the broker/MerchantRisk portion; the RingWatch metrics portion completes in Phase 18 once RingWatch exists

### Pending Todos

None yet.

### Blockers/Concerns

None yet.

## Deferred Items

Items acknowledged and carried forward from previous milestone close:

| Category | Item | Status | Deferred At |
|----------|------|--------|-------------|
| *(none)* | | | |

## Session Continuity

Last session: 2026-08-15
Stopped at: Phase C3 executed, gate passed (PartitionLogTest 6/6). Next: Phase C4 — Rate Limiter (ratelimit/TokenBucketRateLimiter.java packed AtomicLong, RateLimitConfig, RateLimitExceededException, ConnectionRateLimits)
Resume file: None

## Toolchain Note

JDK 21 (C:\Program Files\Microsoft\jdk-21.0.12.8-hotspot) + Maven 3.9.9 (C:\tools\apache-maven-3.9.9) installed 2026-08-15; JAVA_HOME/MAVEN_HOME/PATH set at User scope. Shells opened before that date won't see them — invoke via: cmd /c "set JAVA_HOME=C:\Program Files\Microsoft\jdk-21.0.12.8-hotspot&& C:\tools\apache-maven-3.9.9\bin\mvn.cmd <args>" or a wrapper batch that does the same.
