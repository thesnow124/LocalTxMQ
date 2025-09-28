package com.github.localtxmq.rocketmq.producer;

import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.core.messaging.SendCallback;
import com.github.localtxmq.core.messaging.SendOutcome;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;

public class RocketMqMessageSender implements MessageSender {

    private final RocketMQTemplate rocketMQTemplate;

    public RocketMqMessageSender(RocketMQTemplate rocketMQTemplate) {
        this.rocketMQTemplate = rocketMQTemplate;
    }

    @Override
    public SendOutcome syncSend(MessageParam param) {
        Message<String> message = buildMessage(param);
        SendResult res = rocketMQTemplate.syncSend(buildTopic(param), message);
        return SendOutcome.builder()
                .success(res != null)
                .msgId(res == null ? null : res.getMsgId())
                .errorMessage(null)
                .build();
    }

    @Override
    public void asyncSend(MessageParam param, SendCallback callback) {
        Message<String> message = buildMessage(param);
        rocketMQTemplate.asyncSend(buildTopic(param), message, new org.apache.rocketmq.client.producer.SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                if (callback != null) {
                    callback.onComplete(SendOutcome.builder()
                            .success(true)
                            .msgId(sendResult == null ? null : sendResult.getMsgId())
                            .build(), null);
                }
            }

            @Override
            public void onException(Throwable e) {
                if (callback != null) {
                    callback.onComplete(SendOutcome.builder()
                            .success(false)
                            .errorMessage(e == null ? null : e.getMessage())
                            .build(), e);
                }
            }
        });
    }

    @Override
    public void asyncSendOrderly(MessageParam param, String shardingKey, SendCallback callback) {
        Message<String> message = buildMessage(param);
        rocketMQTemplate.asyncSendOrderly(buildTopic(param), message, shardingKey, new org.apache.rocketmq.client.producer.SendCallback() {
            @Override
            public void onSuccess(SendResult sendResult) {
                if (callback != null) {
                    callback.onComplete(SendOutcome.builder()
                            .success(true)
                            .msgId(sendResult == null ? null : sendResult.getMsgId())
                            .build(), null);
                }
            }

            @Override
            public void onException(Throwable e) {
                if (callback != null) {
                    callback.onComplete(SendOutcome.builder()
                            .success(false)
                            .errorMessage(e == null ? null : e.getMessage())
                            .build(), e);
                }
            }
        });
    }

    @Override
    public void onewaySend(MessageParam param) {
        Message<String> message = buildMessage(param);
        rocketMQTemplate.sendOneWay(buildTopic(param), message);
    }

    private static String buildTopic(MessageParam param) {
        String dest = param.getSpec() == null ? null : param.getSpec().getDestination();
        String rk = param.getSpec() == null ? null : param.getSpec().getRouteKey();
        if (rk != null && !rk.isEmpty()) {
            return dest + ":" + rk;
        }
        return dest;
    }

    private static Message<String> buildMessage(MessageParam param) {
        return MessageBuilder.withPayload(param.getBody())
                .setHeader(MessageConst.PROPERTY_KEYS, param.getMsgKey())
                .build();
    }
}
