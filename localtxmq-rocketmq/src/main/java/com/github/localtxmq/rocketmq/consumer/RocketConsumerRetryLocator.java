package com.github.localtxmq.rocketmq.consumer;

import com.github.localtxmq.core.consumer.ConsumerRetry;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.starter.spi.ConsumerRetryLocator;
import jakarta.annotation.PostConstruct;
import lombok.RequiredArgsConstructor;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;

import java.util.HashMap;
import java.util.List;
import java.util.Map;

@RequiredArgsConstructor
public class RocketConsumerRetryLocator implements ConsumerRetryLocator {
    private final List<ConsumerRetry> consumerRetryList;
    private final Map<String, ConsumerRetry> map = new HashMap<>(16);

    @PostConstruct
    public void init() {
        if (consumerRetryList == null) return;
        for (ConsumerRetry c : consumerRetryList) {
            RocketMQMessageListener ann = c.getClass().getDeclaredAnnotation(RocketMQMessageListener.class);
            if (ann == null) continue;
            String topic = ann.topic();
            if (topic != null && !topic.isEmpty()) map.put(topic, c);
        }
    }

    @Override
    public ConsumerRetry resolve(MessageRecord record) {
        if (record == null || record.getSpec() == null) return null;
        return map.get(record.getSpec().getDestination());
    }
}

