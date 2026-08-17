package dev.conduit.demo;

import dev.conduit.merchantrisk.MerchantRiskEngine;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

@Configuration
public class MerchantRiskAutoConfiguration {

    @Value("${merchantrisk.rules-path:merchantrisk-rules.yml}")
    private String rulesPath;

    @Bean
    public MerchantRiskEngine merchantRiskEngine() {
        return MerchantRiskEngine.builder(rulesPath).build();
    }
}
