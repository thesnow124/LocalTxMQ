package com.github.localtxmq.rocketmq.consumer;

import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import com.github.localtxmq.starter.consumer.ConsumptionRecorder;
import com.github.localtxmq.rocketmq.transport.RocketTransportSpec;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Pointcut;

import java.nio.charset.StandardCharsets;

@Slf4j
@Aspect
@RequiredArgsConstructor
public class ConsumerListenerAspect {
    private final MessageRecordRepository messageRecordRepository;
    private final LocalTxmqProperties properties;

    @Pointcut("execution(* org.apache.rocketmq.spring.core.RocketMQListener.onMessage(..))")
    public void pointcut() {}

    @Around("pointcut()")
    public Object around(ProceedingJoinPoint joinPoint) throws Throwable {
        Object arg0 = joinPoint.getArgs()[0];
        if (!(arg0 instanceof MessageExt)) {
            return joinPoint.proceed();
        }
        MessageExt messageExt = (MessageExt) arg0;
        String topic = messageExt.getTopic();
        String tags = messageExt.getTags();
        String keys = messageExt.getKeys();
        String body = new String(messageExt.getBody(), StandardCharsets.UTF_8);
        String begin = String.format("LocalTxMQ consume begin: topic=%s, tags=%s, keys=%s", topic, tags, keys);
        MessageRecord record = new MessageRecord()
                .setMessageType(MessageType.CONSUMER)
                .setModel(null)
                .setSpec(new RocketTransportSpec(topic, tags))
                .setMsgId(messageExt.getMsgId())
                .setMsgKey(keys)
                .setBody(body)
                .setStatus(EnumMessageStatus.DOING)
                .setCurrentRetryTimes(0);
        String failMsg = String.format("LocalTxMQ consume failed: topic=%s, tags=%s, keys=%s, cause={} ", topic, tags, keys);
        return ConsumptionRecorder.recordConsume(joinPoint::proceed, record, messageRecordRepository, properties.getBusinessExceptionClass(), log, begin, failMsg);
    }
}
