package com.github.localtxmq.core.consumer;

public interface ConsumerRetry {
    void retry(String body, String tags);

    default boolean isRetry() { return true; }
}

