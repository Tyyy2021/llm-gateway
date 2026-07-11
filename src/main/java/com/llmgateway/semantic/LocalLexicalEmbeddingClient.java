package com.llmgateway.semantic;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Locale;
import java.util.regex.Pattern;
import org.springframework.stereotype.Component;
import reactor.core.publisher.Mono;

@Component
public class LocalLexicalEmbeddingClient implements EmbeddingClient {

    public static final int DEFAULT_DIMENSIONS = 256;

    private static final Pattern SPLIT_PATTERN = Pattern.compile("[^\\p{IsAlphabetic}\\p{IsDigit}]+");

    private final int dimensions;

    public LocalLexicalEmbeddingClient() {
        this(DEFAULT_DIMENSIONS);
    }

    public LocalLexicalEmbeddingClient(int dimensions) {
        this.dimensions = dimensions;
    }

    @Override
    public Mono<EmbeddingResult> embed(String model, String input) {
        return Mono.fromSupplier(() -> {
            float[] vector = embed(input);
            return new EmbeddingResult(vector, "local-lexical", model, vector.length, null);
        });
    }

    public static float cosine(float[] left, float[] right) {
        double dot = 0;
        double leftNorm = 0;
        double rightNorm = 0;
        int dimensions = Math.min(left.length, right.length);
        for (int i = 0; i < dimensions; i++) {
            dot += left[i] * right[i];
            leftNorm += left[i] * left[i];
            rightNorm += right[i] * right[i];
        }
        if (leftNorm == 0 || rightNorm == 0) {
            return 0.0f;
        }
        return (float) (dot / (Math.sqrt(leftNorm) * Math.sqrt(rightNorm)));
    }

    private float[] embed(String input) {
        float[] vector = new float[dimensions];
        if (input == null || input.isBlank()) {
            return vector;
        }
        for (String token : SPLIT_PATTERN.split(input.toLowerCase(Locale.ROOT))) {
            if (token.isBlank()) {
                continue;
            }
            int index = Math.floorMod(stableHash(token), dimensions);
            vector[index] += 1.0f;
        }
        normalize(vector);
        return vector;
    }

    private void normalize(float[] vector) {
        double sum = 0;
        for (float value : vector) {
            sum += value * value;
        }
        if (sum == 0) {
            return;
        }
        float norm = (float) Math.sqrt(sum);
        for (int i = 0; i < vector.length; i++) {
            vector[i] = vector[i] / norm;
        }
    }

    private int stableHash(String token) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            byte[] hash = digest.digest(token.getBytes(StandardCharsets.UTF_8));
            return Integer.parseUnsignedInt(HexFormat.of().formatHex(hash, 0, 4), 16);
        } catch (NoSuchAlgorithmException ex) {
            throw new IllegalStateException("SHA-256 is not available", ex);
        }
    }
}
