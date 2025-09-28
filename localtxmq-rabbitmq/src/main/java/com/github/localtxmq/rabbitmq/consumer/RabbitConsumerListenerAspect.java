package com.github.localtxmq.rabbitmq.consumer;

import com.github.localtxmq.core.constants.LocalTxHeaders;
import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import com.github.localtxmq.starter.consumer.ConsumptionRecorder;
import com.github.localtxmq.rabbitmq.transport.RabbitTransportSpec;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Pointcut;
import org.springframework.amqp.support.AmqpHeaders;

import java.nio.charset.StandardCharsets;

@Slf4j
@Aspect
@RequiredArgsConstructor
public class RabbitConsumerListenerAspect {
    private final MessageRecordRepository repository;
    private final LocalTxmqProperties properties;

    @Pointcut("@annotation(org.springframework.amqp.rabbit.annotation.RabbitListener)")
    public void rabbitListenerPointcut() {}

    @Around("rabbitListenerPointcut()")
    public Object around(ProceedingJoinPoint pjp) throws Throwable {
        // Try to find AMQP Message or Spring Messaging Message
        String exchange = null;
        String routingKey = null;
        String queue = null;
        String msgKey = "";
        String msgId = null;
        String body;

        Object amqpMessageObj = null;
        Object springMessageObj = null;
        for (Object arg : pjp.getArgs()) {
            if (amqpMessageObj == null && arg instanceof org.springframework.amqp.core.Message) {
                amqpMessageObj = arg; break;
            }
            if (springMessageObj == null && arg instanceof org.springframework.messaging.Message) {
                springMessageObj = arg; break;
            }
        }

        if (amqpMessageObj != null) {
            org.springframework.amqp.core.Message message = (org.springframework.amqp.core.Message) amqpMessageObj;
            exchange = message.getMessageProperties().getReceivedExchange();
            routingKey = message.getMessageProperties().getReceivedRoutingKey();
            queue = message.getMessageProperties().getConsumerQueue();
            msgKey = (String) message.getMessageProperties().getHeaders().getOrDefault(LocalTxHeaders.MSG_KEY, "");
            msgId = message.getMessageProperties().getMessageId();
            body = new String(message.getBody(), StandardCharsets.UTF_8);
        } else if (springMessageObj != null) {
            org.springframework.messaging.Message<?> sm = (org.springframework.messaging.Message<?>) springMessageObj;
            Object ex = sm.getHeaders().get(AmqpHeaders.RECEIVED_EXCHANGE);
            Object rk = sm.getHeaders().get(AmqpHeaders.RECEIVED_ROUTING_KEY);
            Object q = sm.getHeaders().get(AmqpHeaders.CONSUMER_QUEUE);
            Object mk = sm.getHeaders().get(LocalTxHeaders.MSG_KEY);
            exchange = ex == null ? null : ex.toString();
            routingKey = rk == null ? null : rk.toString();
            queue = q == null ? null : q.toString();
            msgKey = mk == null ? "" : mk.toString();
            Object payload = sm.getPayload();
            if (payload instanceof byte[]) {
                body = new String((byte[]) payload, StandardCharsets.UTF_8);
            } else {
                body = payload == null ? "" : payload.toString();
            }
        } else {
            // No recognizable message type, proceed without logging
            return pjp.proceed();
        }

        // Build record with spec
        MessageRecord record = new MessageRecord()
                .setMessageType(MessageType.CONSUMER)
                .setModel(null)
                .setSpec(new RabbitTransportSpec(exchange, routingKey, queue))
                .setMsgId(msgId)
                .setMsgKey(msgKey)
                .setBody(body)
                .setStatus(EnumMessageStatus.DOING)
                .setCurrentRetryTimes(0);
        String begin = String.format("LocalTxMQ Rabbit consume begin: queue=%s, routingKey=%s, msgKey=%s", queue, routingKey, msgKey);
        String fail = String.format("LocalTxMQ Rabbit consume failed, queue=%s, routingKey=%s, msgKey=%s, cause={}", queue, routingKey, msgKey);
        return ConsumptionRecorder.recordConsume(pjp::proceed, record, repository, properties.getBusinessExceptionClass(), log, begin, fail);
    }
}
