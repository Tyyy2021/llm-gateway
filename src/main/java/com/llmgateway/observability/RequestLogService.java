package com.llmgateway.observability;

public interface RequestLogService {

    void publish(RequestLog requestLog);
}
