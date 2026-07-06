package com.llmgateway.stream;

import com.llmgateway.observability.GatewayTelemetry;
import com.llmgateway.pipeline.GatewayContext;
import com.llmgateway.pipeline.GatewayPreflight;
import com.llmgateway.pipeline.GatewayResponseHeaderFactory;
import com.llmgateway.resilience.ResilientCaller;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.http.codec.ServerSentEvent;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

@Component
public class StreamGatewayPipeline {

    private final GatewayPreflight preflight;
    private final ResilientCaller resilientCaller;
    private final GatewayResponseHeaderFactory headerFactory;
    private final GatewayTelemetry telemetry;

    public StreamGatewayPipeline(
            GatewayPreflight preflight,
            ResilientCaller resilientCaller,
            GatewayResponseHeaderFactory headerFactory,
            GatewayTelemetry telemetry) {
        this.preflight = preflight;
        this.resilientCaller = resilientCaller;
        this.headerFactory = headerFactory;
        this.telemetry = telemetry;
    }

    public Mono<StreamGatewayResponse> handle(GatewayContext context) {
        return preflight.prepare(context)
                .then(Mono.fromSupplier(() -> response(context)))
                .doOnError(error -> telemetry.recordStreamSetupError(context, error));
    }

    private StreamGatewayResponse response(GatewayContext context) {
        HttpHeaders headers = headerFactory.create(context, false);
        headers.setContentType(MediaType.TEXT_EVENT_STREAM);

        Flux<ServerSentEvent<String>> body = telemetry.instrumentStream(context, resilientCaller.callStream(context));
        return new StreamGatewayResponse(headers, body);
    }
}
