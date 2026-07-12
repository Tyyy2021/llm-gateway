package com.llmgateway.semantic.redis;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class RedisIndexInfoParserTest {

    @Test
    void parsesHashPrefixAndVectorAttributes() {
        List<Object> response = List.of(
                bytes("index_name"), bytes("idx"),
                bytes("index_definition"), List.of(
                        bytes("key_type"), bytes("HASH"),
                        bytes("prefixes"), List.of(bytes("llmgw:semantic:abc:entry:"))),
                bytes("attributes"), List.of(
                        List.of(bytes("identifier"), bytes("namespace_hash"),
                                bytes("attribute"), bytes("namespace_hash"),
                                bytes("type"), bytes("TAG"),
                                bytes("SEPARATOR"), bytes(","),
                                bytes("flags"), List.of(bytes("CASESENSITIVE"))),
                        List.of(bytes("identifier"), bytes("vector"),
                                bytes("attribute"), bytes("vector"),
                                bytes("type"), bytes("VECTOR"),
                                bytes("algorithm"), bytes("HNSW"),
                                bytes("data_type"), bytes("FLOAT32"),
                                bytes("dim"), 1024L,
                                bytes("distance_metric"), bytes("COSINE"))),
                bytes("num_docs"), bytes("0"));

        RedisIndexInfo info = new RedisIndexInfoParser().parse(response);

        assertThat(info.keyType()).isEqualTo("HASH");
        assertThat(info.prefixes()).containsExactly("llmgw:semantic:abc:entry:");
        assertThat(info.numDocs()).isZero();
        assertThat(info.attributes().get("namespace_hash"))
                .extracting(
                        RedisIndexAttribute::type,
                        RedisIndexAttribute::tagSeparator,
                        RedisIndexAttribute::caseSensitive)
                .containsExactly("TAG", ",", true);
        assertThat(info.attributes().get("vector"))
                .extracting(
                        RedisIndexAttribute::type,
                        RedisIndexAttribute::algorithm,
                        RedisIndexAttribute::dataType,
                        RedisIndexAttribute::dimensions,
                        RedisIndexAttribute::distanceMetric)
                .containsExactly("VECTOR", "HNSW", "FLOAT32", 1024, "COSINE");
    }

    @Test
    void preservesTagSeparatorAndRecognizesCaseSensitiveFlagIgnoringCase() {
        RedisIndexInfo info = new RedisIndexInfoParser().parse(
                responseWithTagFlags(bytes("x"), List.of(bytes("caseSensitive"))));

        assertThat(info.attributes().get("namespace_hash"))
                .extracting(
                        RedisIndexAttribute::tagSeparator,
                        RedisIndexAttribute::caseSensitive)
                .containsExactly("x", true);
    }

    @Test
    void parsesStandaloneCaseSensitiveFlagFromResp2FtInfo() {
        RedisIndexInfo info = new RedisIndexInfoParser().parse(
                responseWithStandaloneTagFlag(bytes(";"), bytes("CASESENSITIVE")));

        assertThat(info.attributes().get("namespace_hash"))
                .extracting(
                        RedisIndexAttribute::tagSeparator,
                        RedisIndexAttribute::caseSensitive)
                .containsExactly(";", true);
    }

    @Test
    void rejectsStandaloneCaseSensitiveFlagOnNonTagAttributeAsAProtocolFailure() {
        assertThatThrownBy(() -> new RedisIndexInfoParser().parse(
                        responseWithStandaloneAttributeFlag(
                                bytes("VECTOR"), bytes(","), bytes("CASESENSITIVE"))))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    @Test
    void rejectsUnknownStandaloneAttributeTailAsAProtocolFailure() {
        assertThatThrownBy(() -> new RedisIndexInfoParser().parse(
                        responseWithStandaloneTagFlag(bytes(","), bytes("SORTABLE"))))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    @Test
    void rejectsFlagsPairWithStandaloneCaseSensitiveTailAsAProtocolFailure() {
        assertThatThrownBy(() -> new RedisIndexInfoParser().parse(
                        responseWithFlagsPairAndStandaloneTail(
                                List.of(bytes("CASESENSITIVE")), bytes("CASESENSITIVE"))))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    @Test
    void rejectsMalformedTagFlagsAsAProtocolFailure() {
        assertThatThrownBy(() -> new RedisIndexInfoParser().parse(
                        responseWithTagFlags(bytes(","), bytes("CASESENSITIVE"))))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    @Test
    void rejectsMalformedDocumentCountAsAProtocolFailure() {
        List<Object> response = List.of(
                bytes("index_definition"), List.of(
                        bytes("key_type"), bytes("HASH"),
                        bytes("prefixes"), List.of(bytes("entry:"))),
                bytes("attributes"), List.of(),
                bytes("num_docs"), bytes("not-a-number"));

        assertThatThrownBy(() -> new RedisIndexInfoParser().parse(response))
                .isInstanceOf(RedisSearchException.class)
                .extracting(error -> ((RedisSearchException) error).failure())
                .isEqualTo(RedisSearchFailure.PROTOCOL);
    }

    private List<Object> responseWithTagFlags(byte[] separator, Object flags) {
        return List.of(
                bytes("index_definition"), List.of(
                        bytes("key_type"), bytes("HASH"),
                        bytes("prefixes"), List.of(bytes("entry:"))),
                bytes("attributes"), List.of(
                        List.of(bytes("identifier"), bytes("namespace_hash"),
                                bytes("attribute"), bytes("namespace_hash"),
                                bytes("type"), bytes("TAG"),
                                bytes("separator"), separator,
                                bytes("flags"), flags)),
                bytes("num_docs"), bytes("0"));
    }

    private List<Object> responseWithStandaloneTagFlag(byte[] separator, byte[] flag) {
        return responseWithStandaloneAttributeFlag(bytes("TAG"), separator, flag);
    }

    private List<Object> responseWithFlagsPairAndStandaloneTail(
            Object flags, byte[] standaloneTail) {
        return List.of(
                bytes("index_definition"), List.of(
                        bytes("key_type"), bytes("HASH"),
                        bytes("prefixes"), List.of(bytes("entry:"))),
                bytes("attributes"), List.of(
                        List.of(bytes("identifier"), bytes("namespace_hash"),
                                bytes("attribute"), bytes("namespace_hash"),
                                bytes("type"), bytes("TAG"),
                                bytes("separator"), bytes(","),
                                bytes("flags"), flags,
                                standaloneTail)),
                bytes("num_docs"), bytes("0"));
    }

    private List<Object> responseWithStandaloneAttributeFlag(
            byte[] type, byte[] separator, byte[] flag) {
        return List.of(
                bytes("index_definition"), List.of(
                        bytes("key_type"), bytes("HASH"),
                        bytes("prefixes"), List.of(bytes("entry:"))),
                bytes("attributes"), List.of(
                        List.of(bytes("identifier"), bytes("namespace_hash"),
                                bytes("attribute"), bytes("namespace_hash"),
                                bytes("type"), type,
                                bytes("separator"), separator,
                                flag)),
                bytes("num_docs"), bytes("0"));
    }

    private byte[] bytes(String value) {
        return value.getBytes(StandardCharsets.UTF_8);
    }
}
