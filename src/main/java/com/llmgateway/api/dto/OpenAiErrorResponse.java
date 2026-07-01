package com.llmgateway.api.dto;

import com.fasterxml.jackson.annotation.JsonInclude;

@JsonInclude(JsonInclude.Include.NON_NULL)
public record OpenAiErrorResponse(ErrorBody error) {

    public static OpenAiErrorResponse of(String type, String message, int code) {
        return new OpenAiErrorResponse(new ErrorBody(type, message, code));
    }

    public record ErrorBody(String type, String message, int code) {
    }
}
