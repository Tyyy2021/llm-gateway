package com.llmgateway.semantic.redis;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.util.Objects;

public final class Float32VectorCodec {
    private static final int BYTES_PER_FLOAT = Float.BYTES;

    public byte[] encode(float[] vector, int expectedDimensions) {
        Objects.requireNonNull(vector, "vector");
        validateDimensions(vector.length, expectedDimensions);
        ByteBuffer buffer = ByteBuffer
                .allocate(vector.length * BYTES_PER_FLOAT)
                .order(ByteOrder.LITTLE_ENDIAN);
        for (float value : vector) {
            if (!Float.isFinite(value)) {
                throw new IllegalArgumentException("Vector contains a non-finite value");
            }
            buffer.putFloat(value);
        }
        return buffer.array();
    }

    public float[] decode(byte[] bytes, int expectedDimensions) {
        Objects.requireNonNull(bytes, "bytes");
        if (expectedDimensions <= 0 || bytes.length != expectedDimensions * BYTES_PER_FLOAT) {
            throw new IllegalArgumentException(
                    "Vector byte length does not match configuration");
        }
        ByteBuffer buffer = ByteBuffer.wrap(bytes).order(ByteOrder.LITTLE_ENDIAN);
        float[] vector = new float[expectedDimensions];
        for (int index = 0; index < expectedDimensions; index++) {
            float value = buffer.getFloat();
            if (!Float.isFinite(value)) {
                throw new IllegalArgumentException("Vector contains a non-finite value");
            }
            vector[index] = value;
        }
        return vector;
    }

    private void validateDimensions(int actual, int expected) {
        if (expected <= 0 || actual != expected) {
            throw new IllegalArgumentException(
                    "Vector dimensions do not match configuration");
        }
    }
}
