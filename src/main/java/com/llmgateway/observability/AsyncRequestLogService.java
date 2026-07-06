package com.llmgateway.observability;

import jakarta.annotation.PostConstruct;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Sinks;
import reactor.core.scheduler.Schedulers;

@Component
public class AsyncRequestLogService implements RequestLogService {

    private static final Logger log = LoggerFactory.getLogger(AsyncRequestLogService.class);

    private final Sinks.Many<RequestLog> sink = Sinks.many()
            .multicast()
            .onBackpressureBuffer(10_000, false);

    @PostConstruct
    void subscribe() {
        sink.asFlux()
                .publishOn(Schedulers.boundedElastic())
                .onBackpressureDrop(dropped ->
                        log.warn("Dropped request log because async log sink is overloaded: requestId={}", dropped.requestId()))
                .subscribe(requestLog -> log.info(
                        "request_log requestId={} keyId={} tenant={} model={} provider={} cache={} status={} inputTokens={} outputTokens={} costUsd={} savedUsd={} latencyMs={}",
                        requestLog.requestId(),
                        requestLog.keyId(),
                        requestLog.tenant(),
                        requestLog.model(),
                        requestLog.provider(),
                        requestLog.cacheStatus(),
                        requestLog.status(),
                        requestLog.inputTokens(),
                        requestLog.outputTokens(),
                        requestLog.costUsd(),
                        requestLog.savedUsd(),
                        requestLog.latencyMillis()));
    }

    @Override
    public void publish(RequestLog requestLog) {
        sink.tryEmitNext(requestLog);
    }
}
