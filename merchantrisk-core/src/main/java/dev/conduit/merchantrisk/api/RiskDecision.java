package dev.conduit.merchantrisk.api;

/**
 * WHY sealed interface with nested records:
 * Callers pattern-match on the decision:
 *   switch (decision) {
 *     case Allow a  -> ...
 *     case Flag f   -> log(f.reason())
 *     case Block b  -> reject(b.reason())
 *   }
 * The sealed type makes it impossible to miss a case at compile time.
 * Nested records avoids polluting the top-level package with Allow/Flag/Block
 * names and keeps all three variants together for readability.
 */
public sealed interface RiskDecision permits RiskDecision.Allow, RiskDecision.Flag, RiskDecision.Block {

    record Allow(String merchantId, long evaluationMs) implements RiskDecision {}

    record Flag(String merchantId, String reason, String ruleId, long evaluationMs) implements RiskDecision {}

    record Block(String merchantId, String reason, String ruleId, long evaluationMs) implements RiskDecision {}
}
