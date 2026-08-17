package dev.conduit.merchantrisk.rules;

import dev.conduit.merchantrisk.circuit.CircuitBreakerConfig;
import dev.conduit.merchantrisk.velocity.VelocityRule;
import org.yaml.snakeyaml.Yaml;

import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.*;

/**
 * WHY SnakeYAML with manual mapping (not Jackson YAML):
 * The YAML DSL maps to a sealed condition hierarchy with structural recursion.
 * Jackson requires annotations on sealed types or custom deserializers for
 * every branch. Manual mapping keeps the parsing logic in one place and
 * visible — easier to debug a missing "operator" field at parse time than
 * a runtime ClassCastException deep in an agent loop.
 *
 * WHY reload():
 * Rules change more often than code. Hot-reload lets ops teams add a velocity
 * rule or lower a threshold without a deploy. reload() re-reads the file and
 * atomically swaps the in-memory list.
 */
public class RuleLoader {

    private final String resourcePath;
    private volatile List<RiskRule> rules = List.of();
    private volatile List<VelocityRule> velocityRules = List.of();
    private volatile CircuitBreakerConfig circuitBreakerConfig = CircuitBreakerConfig.defaults();

    public RuleLoader(String resourcePath) {
        this.resourcePath = resourcePath;
    }

    public void load() {
        try (InputStream in = openStream()) {
            if (in == null) {
                throw new InvalidRuleConfigException("Rules file not found: " + resourcePath);
            }
            parseAndApply(in);
        } catch (InvalidRuleConfigException e) {
            throw e;
        } catch (Exception e) {
            throw new InvalidRuleConfigException("Failed to load rules from: " + resourcePath, e);
        }
    }

    public void reload() {
        load();
    }

    public List<RiskRule> getRules() {
        return rules;
    }

    public List<VelocityRule> getVelocityRules() {
        return velocityRules;
    }

    public CircuitBreakerConfig getCircuitBreakerConfig() {
        return circuitBreakerConfig;
    }

    @SuppressWarnings("unchecked")
    private void parseAndApply(InputStream in) {
        Map<String, Object> doc = new Yaml().load(in);
        if (doc == null) throw new InvalidRuleConfigException("Empty rules file");

        List<RiskRule> parsed = new ArrayList<>();
        List<?> rawRules = (List<?>) doc.get("rules");
        if (rawRules != null) {
            for (Object raw : rawRules) {
                parsed.add(parseRule((Map<String, Object>) raw));
            }
        }

        List<VelocityRule> parsedVelocity = new ArrayList<>();
        List<?> rawVelocity = (List<?>) doc.get("velocity");
        if (rawVelocity != null) {
            for (Object raw : rawVelocity) {
                parsedVelocity.add(parseVelocityRule((Map<String, Object>) raw));
            }
        }

        CircuitBreakerConfig parsedCb = CircuitBreakerConfig.defaults();
        Map<String, Object> rawCb = (Map<String, Object>) doc.get("circuit_breaker");
        if (rawCb != null) {
            parsedCb = parseCircuitBreaker(rawCb);
        }

        this.rules = List.copyOf(parsed);
        this.velocityRules = List.copyOf(parsedVelocity);
        this.circuitBreakerConfig = parsedCb;
    }

    @SuppressWarnings("unchecked")
    private RiskRule parseRule(Map<String, Object> map) {
        requireKey(map, "id", "rules[*]");
        requireKey(map, "condition", "rules[*]");
        requireKey(map, "action", "rules[*]");

        String id = (String) map.get("id");
        int priority = map.containsKey("priority") ? (int) map.get("priority") : 0;
        RuleCondition condition = parseCondition((Map<String, Object>) map.get("condition"), id);
        String action = (String) map.get("action");
        String reason = (String) map.getOrDefault("reason", "");

        return new RiskRule(id, priority, condition, action, reason);
    }

    @SuppressWarnings("unchecked")
    private RuleCondition parseCondition(Map<String, Object> map, String ruleId) {
        if (map == null) throw new InvalidRuleConfigException("null condition in rule: " + ruleId);

        if (map.containsKey("and")) {
            List<?> children = (List<?>) map.get("and");
            List<RuleCondition> parsed = new ArrayList<>();
            for (Object c : children) parsed.add(parseCondition((Map<String, Object>) c, ruleId));
            return new AndCondition(parsed);
        }
        if (map.containsKey("or")) {
            List<?> children = (List<?>) map.get("or");
            List<RuleCondition> parsed = new ArrayList<>();
            for (Object c : children) parsed.add(parseCondition((Map<String, Object>) c, ruleId));
            return new OrCondition(parsed);
        }
        if (map.containsKey("not")) {
            Object child = map.get("not");
            return new NotCondition(parseCondition((Map<String, Object>) child, ruleId));
        }
        if (map.containsKey("field")) {
            return parseFieldCondition(map, ruleId);
        }
        throw new InvalidRuleConfigException("Unrecognized condition structure in rule: " + ruleId + ", keys: " + map.keySet());
    }

    private RuleCondition parseFieldCondition(Map<String, Object> map, String ruleId) {
        requireKey(map, "field", "rules[" + ruleId + "].condition");
        requireKey(map, "operator", "rules[" + ruleId + "].condition");
        requireKey(map, "value", "rules[" + ruleId + "].condition");

        String field = (String) map.get("field");
        String opStr = (String) map.get("operator");
        Object value = map.get("value");

        Operator operator;
        try {
            operator = Operator.valueOf(opStr);
        } catch (IllegalArgumentException e) {
            throw new InvalidRuleConfigException("Unknown operator '" + opStr + "' in rule: " + ruleId);
        }

        return new FieldCondition(field, operator, value);
    }

    @SuppressWarnings("unchecked")
    private VelocityRule parseVelocityRule(Map<String, Object> map) {
        requireKey(map, "id", "velocity[*]");
        requireKey(map, "key_fields", "velocity[*]");
        requireKey(map, "max_count", "velocity[*]");
        requireKey(map, "window_seconds", "velocity[*]");

        String id = (String) map.get("id");
        List<String> keyFields = (List<String>) map.get("key_fields");
        int maxCount = (int) map.get("max_count");
        int windowSeconds = (int) map.get("window_seconds");
        String action = (String) map.getOrDefault("action", "FLAG");

        return new VelocityRule(id, keyFields, maxCount, windowSeconds, action);
    }

    private CircuitBreakerConfig parseCircuitBreaker(Map<String, Object> map) {
        double threshold = ((Number) map.getOrDefault("fraud_rate_threshold", 0.10)).doubleValue();
        int window = (int) map.getOrDefault("evaluation_window", 100);
        int cooldown = (int) map.getOrDefault("cooldown_seconds", 300);
        return new CircuitBreakerConfig(threshold, window, cooldown);
    }

    private void requireKey(Map<String, Object> map, String key, String context) {
        if (!map.containsKey(key) || map.get(key) == null) {
            throw new InvalidRuleConfigException("Missing required field '" + key + "' in " + context);
        }
    }

    private InputStream openStream() {
        // try as classpath resource first, then file path
        InputStream in = getClass().getClassLoader().getResourceAsStream(resourcePath);
        if (in != null) return in;
        try {
            return Files.newInputStream(Path.of(resourcePath));
        } catch (Exception e) {
            return null;
        }
    }
}
