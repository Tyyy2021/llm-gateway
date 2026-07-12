package com.llmgateway.semantic.redis;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class Float32VectorCodecTest {

    @Test
    void encodesLittleEndianFloat32AndRoundTrips() {
        Float32VectorCodec codec = new Float32VectorCodec();

        byte[] encoded = codec.encode(new float[]{1.0f, -2.5f}, 2);

        assertThat(encoded).containsExactly(new byte[]{
                0x00, 0x00, (byte) 0x80, 0x3f,
                0x00, 0x00, 0x20, (byte) 0xc0});
        assertThat(codec.decode(encoded, 2)).containsExactly(1.0f, -2.5f);
    }

    @Test
    void rejectsDimensionAndNonFiniteValues() {
        Float32VectorCodec codec = new Float32VectorCodec();

        assertThatThrownBy(() -> codec.encode(new float[]{1.0f}, 2))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Vector dimensions do not match configuration");
        assertThatThrownBy(() -> codec.encode(new float[]{Float.NaN}, 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Vector contains a non-finite value");
        assertThatThrownBy(() -> codec.decode(new byte[5], 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessage("Vector byte length does not match configuration");
    }
}
