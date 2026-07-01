package com.llmgateway.auth;

import reactor.core.publisher.Mono;

public interface ApiKeyService {

    Mono<ApiKeyInfo> authenticate(String bearerToken);
}
