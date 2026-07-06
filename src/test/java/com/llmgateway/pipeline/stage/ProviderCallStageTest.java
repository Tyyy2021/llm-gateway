package com.llmgateway.pipeline.stage;

import com.llmgateway.api.dto.ChatMessage;
import com.llmgateway.api.dto.ChatRequest;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.resilience.ResilientCaller;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.springframework.http.HttpHeaders;
import org.springframework.http.codec.ServerSentEvent;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.test.StepVerifier;

import static org.assertj.core.api.Assertions.assertThat;

class ProviderCallStageTest {

    @Test
    void marksProviderBackedOnlyAfterSuccessfulProviderResponse() {
        GatewayContext context = GatewayContext.create(request(), HttpHeaders.EMPTY);
        ProviderCallStage stage = new ProviderCallStage(new StubResilientCaller(Mono.just(Map.of("ok", true))));

        StepVerifier.create(stage.handle(context, ignored -> Mono.empty()))
                .assertNext(response -> assertThat(response.body()).isEqualTo(Map.of("ok", true)))
                .verifyComplete();

        assertThat(context.providerBackedResponse()).isTrue();
    }

    @Test
    void doesNotMarkProviderBackedWhenProviderErrors() {
        GatewayContext context = GatewayContext.create(request(), HttpHeaders.EMPTY);
        ProviderCallStage stage = new ProviderCallStage(new StubResilientCaller(Mono.error(new IllegalStateException("fail"))));

        StepVerifier.create(stage.handle(context, ignored -> Mono.empty()))
                .expectErrorMessage("fail")
                .verify();

        assertThat(context.providerBackedResponse()).isFalse();
    }

    private ChatRequest request() {
        ChatMessage message = new ChatMessage();
        message.setRole("user");
        message.setContent("hello");
        ChatRequest request = new ChatRequest();
        request.setModel("deepseek-chat");
        request.setMessages(List.of(message));
        request.setTemperature(0.2);
        return request;
    }

    private record StubResilientCaller(Mono<Object> response) implements ResilientCaller {
        @Override
        public Mono<Object> call(GatewayContext context) {
            return response;
        }

        @Override
        public Flux<ServerSentEvent<String>> callStream(GatewayContext context) {
            return Flux.empty();
        }
    }
}
