package com.llmgateway.semantic;

public class EmbeddingClientException extends RuntimeException {

    private final EmbeddingErrorCategory category;
    private final Integer statusCode;

    public EmbeddingClientException(
            EmbeddingErrorCategory category,
            Integer statusCode,
            String message,
            Throwable cause) {
        super(message, cause);
        this.category = category;
        this.statusCode = statusCode;
    }

    public EmbeddingErrorCategory category() {
        return category;
    }

    public Integer statusCode() {
        return statusCode;
    }
}
