package com.github.localtxmq.core.messaging;

import com.github.localtxmq.core.dto.MessageParam;

/**
 * Abstraction for sending messages to MQ implementations.
 */
public interface MessageSender {

    SendOutcome syncSend(MessageParam param) throws Exception;

    void asyncSend(MessageParam param, SendCallback callback) throws Exception;

    void asyncSendOrderly(MessageParam param, String shardingKey, SendCallback callback) throws Exception;

    void onewaySend(MessageParam param) throws Exception;
}
