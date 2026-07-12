package com.llmgateway.semantic;

public enum EmbeddingErrorCategory {
    CONFIGURATION,
    AUTHENTICATION,
    RATE_LIMIT,
    CLIENT,
    SERVER,
    NETWORK,
    TIMEOUT,
    PROTOCOL
}
