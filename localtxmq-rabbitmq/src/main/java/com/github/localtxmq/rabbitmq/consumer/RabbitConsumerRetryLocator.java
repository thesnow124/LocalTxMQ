package com.github.localtxmq.rabbitmq.consumer;

import com.github.localtxmq.core.consumer.ConsumerRetry;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.starter.spi.ConsumerRetryLocator;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.springframework.amqp.rabbit.annotation.QueueBinding;
import org.springframework.amqp.rabbit.annotation.RabbitListener;

import java.lang.reflect.Method;
import java.util.*;

@RequiredArgsConstructor
public class RabbitConsumerRetryLocator implements ConsumerRetryLocator {
    private final List<ConsumerRetry> consumerRetries;
    private final Map<String, ConsumerRetry> map = new HashMap<>(32);

    @PostConstruct
    public void init() {
        if (consumerRetries == null) return;
        for (ConsumerRetry cr : consumerRetries) {
            Class<?> clazz = cr.getClass();
            RabbitListener classAnn = clazz.getDeclaredAnnotation(RabbitListener.class);
            if (classAnn != null) {
                String q = firstQueueFrom(classAnn);
                if (q != null) { map.put(q, cr); continue; }
            }
            for (Method m : clazz.getDeclaredMethods()) {
                RabbitListener ann = m.getDeclaredAnnotation(RabbitListener.class);
                if (ann != null) {
                    String q = firstQueueFrom(ann);
                    if (q != null) map.putIfAbsent(q, cr);
                }
            }
        }
    }

    private static String firstQueueFrom(RabbitListener ann) {
        if (ann == null) return null;
        String[] queues = ann.queues();
        if (queues != null) {
            for (String q : queues) {
                if (q != null && !q.isEmpty()) return q;
            }
        }
        QueueBinding[] bindings = ann.bindings();
        if (bindings != null) {
            for (QueueBinding b : bindings) {
                if (b.value() != null && b.value().value() != null && !b.value().value().isEmpty())
                    return b.value().value();
            }
        }
        return null;
    }

    @Override
    public ConsumerRetry resolve(MessageRecord record) {
        if (record == null || record.getSpec() == null) return null;
        return map.get(record.getSpec().getQueue());
    }
}

