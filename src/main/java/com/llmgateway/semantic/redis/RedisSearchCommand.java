package com.llmgateway.semantic.redis;

import io.lettuce.core.protocol.ProtocolKeyword;
import java.nio.charset.StandardCharsets;

public enum RedisSearchCommand implements ProtocolKeyword {
    FT_CREATE("FT.CREATE"),
    FT_INFO("FT.INFO"),
    FT_SEARCH("FT.SEARCH");

    private final byte[] bytes;

    RedisSearchCommand(String command) {
        this.bytes = command.getBytes(StandardCharsets.US_ASCII);
    }

    @Override
    public byte[] getBytes() {
        return bytes.clone();
    }
}
