package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

public final class RedisSearchResponseParser {
    public RedisSearchResult parseSearch(List<Object> response) {
        if (response == null
                || response.isEmpty()
                || !(response.getFirst() instanceof Number total)) {
            throw protocol();
        }
        if ((response.size() - 1) % 2 != 0) {
            throw protocol();
        }

        List<RedisSearchHit> hits = new ArrayList<>();
        for (int index = 1; index < response.size(); index += 2) {
            byte[] key = bytes(response.get(index));
            Object fieldContainer = response.get(index + 1);
            if (fieldContainer == null) {
                continue;
            }
            if (!(fieldContainer instanceof List<?> rawFields)
                    || rawFields.size() % 2 != 0) {
                throw protocol();
            }
            Map<String, byte[]> fields = new LinkedHashMap<>();
            for (int fieldIndex = 0; fieldIndex < rawFields.size(); fieldIndex += 2) {
                String name = new String(
                        bytes(rawFields.get(fieldIndex)),
                        StandardCharsets.UTF_8);
                fields.put(name, bytes(rawFields.get(fieldIndex + 1)));
            }
            hits.add(new RedisSearchHit(key, fields));
        }
        return new RedisSearchResult(total.longValue(), hits);
    }

    private byte[] bytes(Object value) {
        if (value instanceof byte[] bytes) {
            return bytes;
        }
        if (value instanceof String string) {
            return string.getBytes(StandardCharsets.UTF_8);
        }
        throw protocol();
    }

    private RedisSearchException protocol() {
        return new RedisSearchException(
                RedisSearchCommand.FT_SEARCH,
                RedisSearchFailure.PROTOCOL,
                null);
    }
}
