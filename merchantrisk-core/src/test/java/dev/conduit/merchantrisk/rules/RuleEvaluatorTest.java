package dev.conduit.merchantrisk.rules;

import dev.conduit.merchantrisk.api.TransactionContext;
import org.junit.jupiter.api.Test;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class RuleEvaluatorTest {

    private final RuleEvaluator evaluator = new RuleEvaluator();

    private TransactionContext ctx(String... kv) {
        var b = TransactionContext.builder();
        for (int i = 0; i < kv.length; i += 2) {
            String key = kv[i];
            String raw = kv[i + 1];
            try { b.field(key, Double.parseDouble(raw)); }
            catch (NumberFormatException e) { b.field(key, raw); }
        }
        return b.build();
    }

    @Test
    void andBothTrue() {
        var cond = new AndCondition(List.of(
            new FieldCondition("amount", Operator.GREATER_THAN, 50000),
            new FieldCondition("card_country", Operator.NOT_EQUALS, "IN")
        ));
        assertThat(evaluator.evaluate(cond, ctx("amount", "60000", "card_country", "US"))).isTrue();
    }

    @Test
    void andSecondFalse() {
        var cond = new AndCondition(List.of(
            new FieldCondition("amount", Operator.GREATER_THAN, 50000),
            new FieldCondition("card_country", Operator.NOT_EQUALS, "IN")
        ));
        assertThat(evaluator.evaluate(cond, ctx("amount", "60000", "card_country", "IN"))).isFalse();
    }

    @Test
    void orFirstFalseSecondTrue() {
        var cond = new OrCondition(List.of(
            new FieldCondition("amount", Operator.GREATER_THAN, 50000),
            new FieldCondition("card_country", Operator.NOT_EQUALS, "IN")
        ));
        assertThat(evaluator.evaluate(cond, ctx("amount", "40000", "card_country", "US"))).isTrue();
    }

    @Test
    void notNegates() {
        var cond = new NotCondition(new FieldCondition("amount", Operator.GREATER_THAN, 50000));
        assertThat(evaluator.evaluate(cond, ctx("amount", "60000"))).isFalse();
        assertThat(evaluator.evaluate(cond, ctx("amount", "40000"))).isTrue();
    }

    @Test
    void betweenInclusiveBounds() {
        var cond = new FieldCondition("hour_of_day", Operator.BETWEEN, List.of(2, 4));
        assertThat(evaluator.evaluate(cond, ctx("hour_of_day", "3"))).isTrue();
        assertThat(evaluator.evaluate(cond, ctx("hour_of_day", "2"))).isTrue();
        assertThat(evaluator.evaluate(cond, ctx("hour_of_day", "4"))).isTrue();
        assertThat(evaluator.evaluate(cond, ctx("hour_of_day", "5"))).isFalse();
    }

    @Test
    void inOperator() {
        var cond = new FieldCondition("card_country", Operator.IN, List.of("US", "GB"));
        assertThat(evaluator.evaluate(cond, ctx("card_country", "US"))).isTrue();
        assertThat(evaluator.evaluate(cond, ctx("card_country", "IN"))).isFalse();
    }

    @Test
    void notInOperator() {
        var cond = new FieldCondition("card_country", Operator.NOT_IN, List.of("US", "GB"));
        assertThat(evaluator.evaluate(cond, ctx("card_country", "US"))).isFalse();
        assertThat(evaluator.evaluate(cond, ctx("card_country", "IN"))).isTrue();
    }

    @Test
    void nestedAndOrNot() {
        // AND( OR(amount>50k, country!=IN), NOT(hour=3) )
        var cond = new AndCondition(List.of(
            new OrCondition(List.of(
                new FieldCondition("amount", Operator.GREATER_THAN, 50000),
                new FieldCondition("card_country", Operator.NOT_EQUALS, "IN")
            )),
            new NotCondition(new FieldCondition("hour_of_day", Operator.EQUALS, 3))
        ));
        // amount=60000 (OR true), hour=5 (NOT true) → true
        assertThat(evaluator.evaluate(cond,
            ctx("amount", "60000", "card_country", "IN", "hour_of_day", "5"))).isTrue();
        // amount=60000 (OR true), hour=3 (NOT false) → false
        assertThat(evaluator.evaluate(cond,
            ctx("amount", "60000", "card_country", "IN", "hour_of_day", "3"))).isFalse();
    }

    @Test
    void missingFieldReturnsFalse() {
        var cond = new FieldCondition("amount", Operator.GREATER_THAN, 50000);
        assertThat(evaluator.evaluate(cond, ctx())).isFalse();
    }
}
