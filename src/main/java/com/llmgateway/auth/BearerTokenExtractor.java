package com.llmgateway.auth;

import com.llmgateway.common.GatewayException;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.util.StringUtils;

@Component
public class BearerTokenExtractor {

    private static final String BEARER_PREFIX = "Bearer ";

    public String extract(HttpHeaders headers) {
        String authorization = headers.getFirst(HttpHeaders.AUTHORIZATION);
        if (!StringUtils.hasText(authorization)) {
            return null;
        }
        if (!authorization.startsWith(BEARER_PREFIX)) {
            throw new GatewayException(
                    HttpStatus.UNAUTHORIZED,
                    "invalid_api_key",
                    "Authorization header must use Bearer scheme");
        }
        return authorization.substring(BEARER_PREFIX.length()).trim();
    }
}
