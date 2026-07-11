package com.llmgateway.config;

import java.io.IOException;
import java.time.Duration;
import org.junit.jupiter.api.Test;
import org.springframework.boot.context.properties.bind.Bindable;
import org.springframework.boot.context.properties.bind.Binder;
import org.springframework.boot.context.properties.source.ConfigurationPropertySources;
import org.springframework.boot.env.YamlPropertySourceLoader;
import org.springframework.core.env.MutablePropertySources;
import org.springframework.core.io.ClassPathResource;

import static org.assertj.core.api.Assertions.assertThat;

class SemanticCacheDemoProfileTest {

    @Test
    void semanticDemoUsesLocalAdaptersAndPricedMockProvider() throws IOException {
        ClassPathResource resource = new ClassPathResource("application-semantic-cache-demo.yml");
        assertThat(resource.exists()).isTrue();

        MutablePropertySources sources = new MutablePropertySources();
        new YamlPropertySourceLoader()
                .load("semantic-cache-demo", resource)
                .forEach(sources::addLast);

        GatewayProperties properties = new Binder(ConfigurationPropertySources.from(sources))
                .bind("gateway", Bindable.of(GatewayProperties.class))
                .orElseThrow(() -> new AssertionError("gateway properties were not bound"));

        assertThat(properties.getAuth().getApiKeys())
                .extracting(GatewayProperties.ApiKey::getTenant)
                .containsExactly("local-dev", "other-demo");
        assertThat(properties.getCache().getExact().isEnabled()).isTrue();
        assertThat(properties.getCache().getSemantic().isEnabled()).isTrue();
        assertThat(properties.getCache().getSemantic().getThreshold()).isEqualTo(0.99);
        assertThat(properties.getCache().getSemantic().getEmbedding().getType()).isEqualTo("local-lexical");
        assertThat(properties.getCache().getSemantic().getVectorStore().getType()).isEqualTo("in-memory");
        assertThat(properties.getProviders()).hasSize(1);
        assertThat(properties.getProviders().getFirst().getType()).isEqualTo("mock");
        assertThat(properties.getProviders().getFirst().getMockDelay()).isEqualTo(Duration.ofMillis(50));
        assertThat(properties.getProviders().getFirst().getPricing()).containsKey("deepseek-chat");
    }
}
