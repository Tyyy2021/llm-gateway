package com.llmgateway.cost;

public record UsageRecord(int inputTokens, int outputTokens, int totalTokens) {
}
