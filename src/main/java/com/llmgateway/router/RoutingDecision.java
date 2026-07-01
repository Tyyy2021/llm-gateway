package com.llmgateway.router;

import com.llmgateway.config.GatewayProperties;
import java.util.List;

public record RoutingDecision(
        GatewayProperties.Provider primary,
        List<GatewayProperties.Provider> fallbacks,
        String strategy
) {
}
