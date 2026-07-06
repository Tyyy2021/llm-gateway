package com.llmgateway.cost;

public record CostRecord(
        UsageRecord usage,
        String pricedProvider,
        double costUsd,
        double savedUsd
) {
}
