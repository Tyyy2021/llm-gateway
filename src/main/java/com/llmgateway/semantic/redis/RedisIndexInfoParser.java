package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;

public final class RedisIndexInfoParser {
    public RedisIndexInfo parse(List<Object> response) {
        Map<String, Object> root = pairs(response);
        Map<String, Object> definition = pairs(list(root.get("index_definition")));
        String keyType = text(definition.get("key_type")).toUpperCase(Locale.ROOT);
        List<String> prefixes = list(definition.get("prefixes")).stream()
                .map(this::text)
                .toList();

        Map<String, RedisIndexAttribute> attributes = new LinkedHashMap<>();
        for (Object rawAttribute : list(root.get("attributes"))) {
            Map<String, Object> values = attributePairs(list(rawAttribute));
            String name = text(values.get("attribute"));
            attributes.put(name, new RedisIndexAttribute(
                    name,
                    optionalText(values.get("type")),
                    optionalRawText(values.get("separator")),
                    hasFlag(values.get("flags"), "CASESENSITIVE"),
                    optionalText(values.get("algorithm")),
                    optionalText(values.get("data_type")),
                    optionalInt(values.get("dim")),
                    optionalText(values.get("distance_metric"))));
        }
        long numDocs = longValue(root.get("num_docs"));
        return new RedisIndexInfo(keyType, prefixes, attributes, numDocs);
    }

    private Map<String, Object> attributePairs(List<?> values) {
        if (values.size() % 2 == 0) {
            return pairs(values);
        }
        Object flag = values.getLast();
        if (!"CASESENSITIVE".equalsIgnoreCase(text(flag))) {
            throw protocol(null);
        }
        Map<String, Object> result = pairs(values.subList(0, values.size() - 1));
        if (result.containsKey("flags")
                || !"TAG".equalsIgnoreCase(text(result.get("type")))) {
            throw protocol(null);
        }
        result.put("flags", List.of(flag));
        return result;
    }

    private Map<String, Object> pairs(List<?> values) {
        if (values.size() % 2 != 0) {
            throw protocol(null);
        }
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < values.size(); index += 2) {
            result.put(
                    text(values.get(index)).toLowerCase(Locale.ROOT),
                    values.get(index + 1));
        }
        return result;
    }

    private List<?> list(Object value) {
        if (value instanceof List<?> list) {
            return list;
        }
        throw protocol(null);
    }

    private String text(Object value) {
        if (value instanceof byte[] bytes) {
            return new String(bytes, StandardCharsets.UTF_8);
        }
        if (value instanceof String string) {
            return string;
        }
        if (value instanceof Number number) {
            return number.toString();
        }
        throw protocol(null);
    }

    private String optionalText(Object value) {
        return value == null ? null : text(value).toUpperCase(Locale.ROOT);
    }

    private String optionalRawText(Object value) {
        return value == null ? null : text(value);
    }

    private boolean hasFlag(Object value, String expected) {
        if (value == null) {
            return false;
        }
        return list(value).stream()
                .map(this::text)
                .anyMatch(flag -> expected.equalsIgnoreCase(flag));
    }

    private Integer optionalInt(Object value) {
        if (value == null) {
            return null;
        }
        try {
            return Integer.valueOf(text(value));
        } catch (NumberFormatException error) {
            throw protocol(error);
        }
    }

    private long longValue(Object value) {
        try {
            return Long.parseLong(text(value));
        } catch (NumberFormatException error) {
            throw protocol(error);
        }
    }

    private RedisSearchException protocol(Throwable cause) {
        return new RedisSearchException(
                RedisSearchCommand.FT_INFO,
                RedisSearchFailure.PROTOCOL,
                cause);
    }
}
