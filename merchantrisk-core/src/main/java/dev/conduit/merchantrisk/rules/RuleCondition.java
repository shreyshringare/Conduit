package dev.conduit.merchantrisk.rules;

/**
 * WHY sealed interface:
 * The rule evaluator must handle every condition type exhaustively. A sealed
 * interface forces the switch in RuleEvaluator to cover all four cases at
 * compile time — adding a new condition without updating the evaluator is a
 * compile error, not a silent wrong result.
 *
 * WHY NOT abstract class:
 * Condition types have no shared state or behavior. Records need an interface,
 * not an abstract class. Structural composition (And wraps List<RuleCondition>)
 * works naturally — no inheritance hierarchy needed.
 */
public sealed interface RuleCondition
        permits AndCondition, OrCondition, NotCondition, FieldCondition {
}
