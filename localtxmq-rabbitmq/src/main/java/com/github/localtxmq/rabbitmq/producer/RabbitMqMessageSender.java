package com.github.localtxmq.rabbitmq.producer;

import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.core.messaging.SendCallback;
import com.github.localtxmq.core.messaging.SendOutcome;
import com.github.localtxmq.rabbitmq.config.LocalTxmqRabbitProperties;
import com.github.localtxmq.core.constants.LocalTxHeaders;
import org.springframework.amqp.core.ReturnedMessage;
import org.springframework.amqp.rabbit.connection.CorrelationData;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.util.StringUtils;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/**
 * RabbitMQ implementation of MessageSender with publisher confirms/returns support.
 * Mapping: topic -> exchange, tags -> routingKey.
 */
public class RabbitMqMessageSender implements MessageSender {

    private final RabbitTemplate rabbitTemplate;
    private final LocalTxmqRabbitProperties props;

    public RabbitMqMessageSender(RabbitTemplate rabbitTemplate, LocalTxmqRabbitProperties props) {
        this.rabbitTemplate = rabbitTemplate;
        this.props = props;
    }

    @Override
    public SendOutcome syncSend(MessageParam param) throws Exception {
        String exchange = param.getSpec() == null ? null : param.getSpec().getDestination();
        String routingKey = param.getSpec() == null ? "" : (StringUtils.hasText(param.getSpec().getRouteKey()) ? param.getSpec().getRouteKey() : "");
        CorrelationData cd = new CorrelationData(param.getMsgKey());
        rabbitTemplate.convertAndSend(exchange, routingKey, param.getBody(), message -> {
            message.getMessageProperties().setHeader(LocalTxHeaders.MSG_KEY, param.getMsgKey());
            return message;
        }, cd);

        // Prefer correlated confirms if configured
        CompletableFuture<CorrelationData.Confirm> confirmFuture = cd.getFuture();
        CompletableFuture<ReturnedMessage> returnedFuture = cd.getReturned();

        if (confirmFuture != null) {
            CorrelationData.Confirm confirm = confirmFuture.get(props.getConfirmTimeoutMs(), TimeUnit.MILLISECONDS);
            boolean ack = confirm != null && confirm.isAck();
            String err = confirm == null ? "confirm timeout" : confirm.getReason();
            // If returns enabled and returned indicates unroutable, treat as failure
            if (props.isUseReturnsCheck() && returnedFuture != null && returnedFuture.isDone()) {
                ReturnedMessage rm = returnedFuture.getNow(null);
                if (rm != null) {
                    ack = false;
                    err = "returned: " + rm.getReplyText();
                }
            }
            return SendOutcome.builder()
                    .success(ack)
                    .msgId(param.getMsgKey())
                    .errorMessage(ack ? null : err)
                    .build();
        }
        // No confirms configured, assume success if no exception
        return SendOutcome.builder().success(true).msgId(param.getMsgKey()).build();
    }

    @Override
    public void asyncSend(MessageParam param, SendCallback callback) {
        String exchange = param.getSpec() == null ? null : param.getSpec().getDestination();
        String routingKey = param.getSpec() == null ? "" : (StringUtils.hasText(param.getSpec().getRouteKey()) ? param.getSpec().getRouteKey() : "");
        CorrelationData cd = new CorrelationData(param.getMsgKey());
        try {
            rabbitTemplate.convertAndSend(exchange, routingKey, param.getBody(), message -> {
                message.getMessageProperties().setHeader(LocalTxHeaders.MSG_KEY, param.getMsgKey());
                return message;
            }, cd);
        } catch (Throwable t) {
            if (callback != null) {
                callback.onComplete(SendOutcome.builder().success(false).errorMessage(t.getMessage()).build(), t);
            }
            return;
        }

        CompletableFuture<CorrelationData.Confirm> confirmFuture = cd.getFuture();
        CompletableFuture<ReturnedMessage> returnedFuture = cd.getReturned();
        if (confirmFuture != null) {
            confirmFuture.whenComplete((confirm, error) -> {
                boolean ack = error == null && confirm != null && confirm.isAck();
                String err = error != null ? error.getMessage() : (confirm == null ? "confirm null" : confirm.getReason());
                if (props.isUseReturnsCheck() && returnedFuture != null && returnedFuture.isDone()) {
                    ReturnedMessage rm = returnedFuture.getNow(null);
                    if (rm != null) {
                        ack = false;
                        err = "returned: " + rm.getReplyText();
                    }
                }
                if (callback != null) {
                    callback.onComplete(SendOutcome.builder()
                            .success(ack)
                            .msgId(param.getMsgKey())
                            .errorMessage(ack ? null : err)
                            .build(), ack ? null : new RuntimeException(err));
                }
            });
        } else {
            if (callback != null) {
                callback.onComplete(SendOutcome.builder().success(true).msgId(param.getMsgKey()).build(), null);
            }
        }
    }

    @Override
    public void asyncSendOrderly(MessageParam param, String shardingKey, SendCallback callback) {
        // RabbitMQ does not guarantee ordering across shards; treat as normal async
        asyncSend(param, callback);
    }

    @Override
    public void onewaySend(MessageParam param) {
        String exchange = param.getSpec() == null ? null : param.getSpec().getDestination();
        String routingKey = param.getSpec() == null ? "" : (StringUtils.hasText(param.getSpec().getRouteKey()) ? param.getSpec().getRouteKey() : "");
        rabbitTemplate.convertAndSend(exchange, routingKey, param.getBody(), message -> {
            message.getMessageProperties().setHeader(LocalTxHeaders.MSG_KEY, param.getMsgKey());
            return message;
        });
    }
}
