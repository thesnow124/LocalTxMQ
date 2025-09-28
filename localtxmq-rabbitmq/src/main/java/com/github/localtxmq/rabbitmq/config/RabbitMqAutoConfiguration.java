package com.github.localtxmq.rabbitmq.config;

import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.rabbitmq.producer.RabbitMqMessageSender;
import org.springframework.amqp.rabbit.core.RabbitTemplate;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;

@AutoConfiguration
@EnableConfigurationProperties(LocalTxmqRabbitProperties.class)
@ConditionalOnClass(RabbitTemplate.class)
public class RabbitMqAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MessageSender.class)
    public MessageSender rabbitMqMessageSender(RabbitTemplate rabbitTemplate,
                                               LocalTxmqRabbitProperties props) {
        return new RabbitMqMessageSender(rabbitTemplate, props);
    }
}
