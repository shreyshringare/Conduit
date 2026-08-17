package dev.conduit.merchantrisk;

public record MerchantRiskConfig(String rulesPath, String conduitBrokerAddress) {
    public MerchantRiskConfig {
        if (rulesPath == null || rulesPath.isBlank())
            throw new IllegalArgumentException("rulesPath must not be blank");
        // conduitBrokerAddress is nullable — null means standalone mode (no Conduit publishing)
    }

    public static MerchantRiskConfig standalone(String rulesPath) {
        return new MerchantRiskConfig(rulesPath, null);
    }
}
