package com.github.localtxmq.starter.adapter.consumer;


import com.github.localtxmq.starter.domain.factory.MessageRecordFactory;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.aspectj.lang.ProceedingJoinPoint;
import org.aspectj.lang.annotation.Around;
import org.aspectj.lang.annotation.Aspect;
import org.aspectj.lang.annotation.Pointcut;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;

import java.nio.charset.StandardCharsets;

/**
 * @author gaoshuanglong
 */
@Slf4j
@Aspect
@Component
@RequiredArgsConstructor
public class ConsumerListenerAspect {
    private final MessageRecordRepository messageRecordRepository;
    @Value("${business-exception-class:com.imile.common.exception.BusinessException}")
    private String businessExceptionClass;


    /**
     * 切入点为实现了org.apache.rocketmq.spring.core.RocketMQListener#onMessage(java.lang.Object)的onMessage方法
     */
    @Pointcut("execution(* org.apache.rocketmq.spring.core.RocketMQListener.onMessage(..))")
    public void pointcut() {
    }


    @Around("pointcut()")
    public Object around(ProceedingJoinPoint joinPoint) {
        MessageExt messageExt = (MessageExt) joinPoint.getArgs()[0];
        String topic = messageExt.getTopic();
        String tags = messageExt.getTags();
        String keys = messageExt.getKeys();
        String body = new String(messageExt.getBody(), StandardCharsets.UTF_8);
        log.info("开始消费：topic={}, tags={}, keys={}, body={}", topic, tags, keys, body);
        //记录消费日志消费中
        MessageRecord messageRecordEntity = MessageRecordFactory.getMessageRecord(messageExt, topic, tags, keys, body);
        Object proceed = null;
        try {
            proceed = joinPoint.proceed();
            messageRecordEntity.success();
        } catch (Throwable e) {
            log.error("消费失败，topic={}, tags={}, keys={}, body={}, 异常原因:{}", topic, tags, keys, body, e.getMessage());
            messageRecordEntity.listenerException(e, businessExceptionClass);
        }
        messageRecordRepository.save(messageRecordEntity);
        return proceed;
    }

}
