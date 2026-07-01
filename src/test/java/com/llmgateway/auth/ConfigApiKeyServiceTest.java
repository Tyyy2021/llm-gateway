package com.llmgateway.auth;

import com.llmgateway.common.GatewayException;
import com.llmgateway.config.GatewayProperties;
import org.junit.jupiter.api.Test;
import reactor.test.StepVerifier;

class ConfigApiKeyServiceTest {

    @Test
    void authenticatesConfiguredHashedKey() {
        ConfigApiKeyService service = new ConfigApiKeyService(propertiesWithDevKey());

        StepVerifier.create(service.authenticate("gw_test_key"))
                .expectNextMatches(key -> key.id().equals("dev-key")
                        && key.tenant().equals("local-dev")
                        && key.rateQps() == 5
                        && key.burst() == 10)
                .verifyComplete();
    }

    @Test
    void rejectsUnknownKey() {
        ConfigApiKeyService service = new ConfigApiKeyService(propertiesWithDevKey());

        StepVerifier.create(service.authenticate("wrong"))
                .expectErrorMatches(error -> error instanceof GatewayException gatewayException
                        && gatewayException.status().value() == 401
                        && gatewayException.type().equals("invalid_api_key"))
                .verify();
    }

    private GatewayProperties propertiesWithDevKey() {
        GatewayProperties properties = new GatewayProperties();
        GatewayProperties.ApiKey apiKey = new GatewayProperties.ApiKey();
        apiKey.setId("dev-key");
        apiKey.setTenant("local-dev");
        apiKey.setKeyHash("dd64f65d484c1e9f334aa12360b5cc4e19690e003743d31d2b4ee2bbc24010cc");
        apiKey.setRateQps(5);
        apiKey.setBurst(10);
        properties.getAuth().getApiKeys().add(apiKey);
        return properties;
    }
}
