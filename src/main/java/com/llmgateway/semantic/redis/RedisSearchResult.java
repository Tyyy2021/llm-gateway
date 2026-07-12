package com.llmgateway.semantic.redis;

import java.util.List;

public record RedisSearchResult(long total, List<RedisSearchHit> hits) {
    public RedisSearchResult {
        hits = List.copyOf(hits);
    }
}
