package com.llmgateway.semantic.redis;

public final class RedisSchemaMismatchException extends RuntimeException {
    public RedisSchemaMismatchException(String message) {
        super(message);
    }
}
