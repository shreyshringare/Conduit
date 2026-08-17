package dev.conduit.merchantrisk.rules;

public class InvalidRuleConfigException extends RuntimeException {
    public InvalidRuleConfigException(String message) {
        super(message);
    }

    public InvalidRuleConfigException(String message, Throwable cause) {
        super(message, cause);
    }
}
