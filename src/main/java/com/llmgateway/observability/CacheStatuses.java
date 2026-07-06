package com.llmgateway.observability;

public final class CacheStatuses {

    public static final String BYPASS = "BYPASS";
    public static final String HIT = "HIT";
    public static final String MISS = "MISS";
    public static final String COALESCED = "COALESCED";
    public static final String SEMANTIC_HIT = "SEMANTIC_HIT";
    public static final String SEMANTIC_MISS = "SEMANTIC_MISS";
    public static final String SEMANTIC_BYPASS = "SEMANTIC_BYPASS";

    private CacheStatuses() {
    }

    public static boolean cacheServed(String status) {
        return HIT.equals(status) || COALESCED.equals(status) || SEMANTIC_HIT.equals(status);
    }
}
