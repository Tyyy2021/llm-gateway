package com.llmgateway.api;

import com.llmgateway.api.dto.OpenAiErrorResponse;
import com.llmgateway.common.GatewayException;
import com.llmgateway.provider.ProviderException;
import org.springframework.http.HttpStatus;
import org.springframework.http.HttpHeaders;
import org.springframework.http.ResponseEntity;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.server.ServerWebInputException;
import reactor.core.publisher.Mono;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(GatewayException.class)
    public Mono<ResponseEntity<OpenAiErrorResponse>> gatewayException(GatewayException ex) {
        HttpHeaders headers = new HttpHeaders();
        ex.retryAfterMillis().ifPresent(retryAfter ->
                headers.add(HttpHeaders.RETRY_AFTER, String.valueOf(Math.max(1, (retryAfter + 999) / 1000))));

        return Mono.just(ResponseEntity.status(ex.status())
                .headers(headers)
                .body(OpenAiErrorResponse.of(ex.type(), ex.getMessage(), ex.status().value())));
    }

    @ExceptionHandler(ProviderException.class)
    public Mono<ResponseEntity<OpenAiErrorResponse>> providerException(ProviderException ex) {
        HttpStatus status = HttpStatus.resolve(ex.statusCode());
        if (status == null) {
            status = HttpStatus.BAD_GATEWAY;
        }
        return Mono.just(ResponseEntity.status(status)
                .body(OpenAiErrorResponse.of("upstream_error", ex.getMessage(), status.value())));
    }

    @ExceptionHandler({
            MethodArgumentNotValidException.class,
            ServerWebInputException.class,
            IllegalArgumentException.class
    })
    public Mono<ResponseEntity<OpenAiErrorResponse>> badRequest(Exception ex) {
        return Mono.just(ResponseEntity.badRequest()
                .body(OpenAiErrorResponse.of("invalid_request_error", ex.getMessage(), 400)));
    }

    @ExceptionHandler(UnsupportedOperationException.class)
    public Mono<ResponseEntity<OpenAiErrorResponse>> unsupported(UnsupportedOperationException ex) {
        return Mono.just(ResponseEntity.status(HttpStatus.NOT_IMPLEMENTED)
                .body(OpenAiErrorResponse.of("not_implemented", ex.getMessage(), 501)));
    }

    @ExceptionHandler(Exception.class)
    public Mono<ResponseEntity<OpenAiErrorResponse>> unexpected(Exception ex) {
        log.error("Unexpected gateway error", ex);
        return Mono.just(ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR)
                .body(OpenAiErrorResponse.of("internal_error", "Unexpected gateway error", 500)));
    }
}
