package com.github.localtxmq.core.messaging;

@FunctionalInterface
public interface SendCallback {
    void onComplete(SendOutcome outcome, Throwable error);
}

