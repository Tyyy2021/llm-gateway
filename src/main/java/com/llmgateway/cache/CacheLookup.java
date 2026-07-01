package com.llmgateway.cache;

public record CacheLookup(boolean hit, String key, Object cached) {

    public static CacheLookup miss(String key) {
        return new CacheLookup(false, key, null);
    }

    public static CacheLookup hit(String key, Object cached) {
        return new CacheLookup(true, key, cached);
    }
}
