package com.llmgateway.ratelimit;

import java.util.List;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.ReactiveStringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.scripting.support.ResourceScriptSource;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class RedisTokenBucketRateLimiter implements RateLimiter {

    private final ReactiveStringRedisTemplate redisTemplate;
    private final DefaultRedisScript<List> script;

    public RedisTokenBucketRateLimiter(ReactiveStringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
        this.script = new DefaultRedisScript<>();
        this.script.setScriptSource(new ResourceScriptSource(new ClassPathResource("redis/token_bucket.lua")));
        this.script.setResultType(List.class);
    }

    @Override
    public Mono<RateLimitResult> tryAcquire(String bucketKey, int ratePerSecond, int burst, int permits) {
        List<String> keys = List.of(bucketKey);
        List<String> args = List.of(
                String.valueOf(ratePerSecond),
                String.valueOf(burst),
                String.valueOf(permits));

        return redisTemplate.execute(script, keys, args)
                .next()
                .map(this::toResult);
    }

    private RateLimitResult toResult(List<?> values) {
        boolean allowed = asLong(values.get(0)) == 1L;
        long retryAfterMillis = asLong(values.get(1));
        long remaining = values.size() > 2 ? asLong(values.get(2)) : 0L;
        return new RateLimitResult(allowed, retryAfterMillis, remaining);
    }

    private long asLong(Object value) {
        if (value instanceof Number number) {
            return number.longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }
}
