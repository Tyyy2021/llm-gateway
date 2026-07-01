package com.llmgateway.provider;

public class ProviderException extends RuntimeException {

    private final int statusCode;

    public ProviderException(int statusCode, String message) {
        super(message);
        this.statusCode = statusCode;
    }

    public int statusCode() {
        return statusCode;
    }
}
