package dev.conduit.merchantrisk.rules;

import dev.conduit.merchantrisk.api.TransactionContext;

import java.util.Collection;
import java.util.List;

/**
 * WHY exhaustive pattern matching switch on RuleCondition:
 * The sealed interface guarantees exactly four permitted types. The switch
 * is verified exhaustive at compile time — no default arm, no instanceof
 * chains. Adding a fifth condition type without handling it here is a
 * compile error, not a runtime ClassCastException.
 *
 * WHY NOT visitor pattern:
 * Visitor requires a double-dispatch interface method on every condition type,
 * spreading evaluation logic across multiple files. Pattern matching switch
 * keeps all evaluation logic in one method — easier to read and trace.
 */
public class RuleEvaluator {

    public boolean evaluate(RuleCondition condition, TransactionContext ctx) {
        return switch (condition) {
            case AndCondition and -> and.conditions().stream().allMatch(c -> evaluate(c, ctx));
            case OrCondition or   -> or.conditions().stream().anyMatch(c -> evaluate(c, ctx));
            case NotCondition not -> !evaluate(not.condition(), ctx);
            case FieldCondition f -> evaluateField(f, ctx);
        };
    }

    private boolean evaluateField(FieldCondition fc, TransactionContext ctx) {
        Object raw = ctx.get(fc.field());
        if (raw == null) return false;

        return switch (fc.operator()) {
            case GREATER_THAN -> numericCompare(raw, fc.value()) > 0;
            case LESS_THAN    -> numericCompare(raw, fc.value()) < 0;
            case EQUALS       -> objectEquals(raw, fc.value());
            case NOT_EQUALS   -> !objectEquals(raw, fc.value());
            case BETWEEN      -> evaluateBetween(raw, fc.value());
            case IN           -> evaluateIn(raw, fc.value());
            case NOT_IN       -> !evaluateIn(raw, fc.value());
        };
    }

    private boolean objectEquals(Object a, Object b) {
        if (a.equals(b)) return true;
        // try numeric equality for mixed int/double (e.g. field=3.0, threshold=3)
        try { return Double.compare(toDouble(a), toDouble(b)) == 0; }
        catch (NumberFormatException e) { return false; }
    }

    private int numericCompare(Object field, Object threshold) {
        return Double.compare(toDouble(field), toDouble(threshold));
    }

    private boolean evaluateBetween(Object field, Object value) {
        // value must be a List of [low, high]
        if (!(value instanceof List<?> bounds) || bounds.size() != 2) return false;
        try {
            double v   = toDouble(field);
            double low = toDouble(bounds.get(0));
            double hi  = toDouble(bounds.get(1));
            return v >= low && v <= hi;
        } catch (NumberFormatException e) {
            return false;
        }
    }

    private boolean evaluateIn(Object field, Object value) {
        if (value instanceof Collection<?> col) {
            for (Object item : col) {
                if (field.equals(item)) return true;
                try {
                    if (objectEquals(field, item)) return true;
                } catch (Exception ignored) {}
            }
            return false;
        }
        return field.equals(value);
    }

    private double toDouble(Object o) {
        if (o instanceof Number n) return n.doubleValue();
        return Double.parseDouble(o.toString());
    }
}
