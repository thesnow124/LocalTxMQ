package com.github.localtxmq.rocketmq.config;

import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.rocketmq.producer.RocketMqMessageSender;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@ConditionalOnClass(RocketMQTemplate.class)
public class RocketMqAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MessageSender.class)
    public MessageSender rocketMqMessageSender(RocketMQTemplate rocketMQTemplate) {
        return new RocketMqMessageSender(rocketMQTemplate);
    }
}

