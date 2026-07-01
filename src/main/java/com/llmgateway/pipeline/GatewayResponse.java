package com.llmgateway.pipeline;

import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;

public record GatewayResponse(HttpStatus status, HttpHeaders headers, Object body) {

    public static GatewayResponse ok(Object body) {
        return new GatewayResponse(HttpStatus.OK, new HttpHeaders(), body);
    }
}
