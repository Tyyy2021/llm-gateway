package com.llmgateway.common;

import java.util.OptionalLong;
import org.springframework.http.HttpStatus;

public class GatewayException extends RuntimeException {

    private final HttpStatus status;
    private final String type;
    private final Long retryAfterMillis;

    public GatewayException(HttpStatus status, String type, String message) {
        this(status, type, message, null);
    }

    public GatewayException(HttpStatus status, String type, String message, Long retryAfterMillis) {
        super(message);
        this.status = status;
        this.type = type;
        this.retryAfterMillis = retryAfterMillis;
    }

    public HttpStatus status() {
        return status;
    }

    public String type() {
        return type;
    }

    public OptionalLong retryAfterMillis() {
        return retryAfterMillis == null ? OptionalLong.empty() : OptionalLong.of(retryAfterMillis);
    }
}
