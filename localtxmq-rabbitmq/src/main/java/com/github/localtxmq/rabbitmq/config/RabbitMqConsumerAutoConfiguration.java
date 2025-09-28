package com.github.localtxmq.rabbitmq.config;

import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.rabbitmq.consumer.RabbitConsumerListenerAspect;
import com.github.localtxmq.rabbitmq.consumer.RabbitMqConsumerRetryTask;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@AutoConfiguration
@ConditionalOnClass(org.springframework.amqp.rabbit.annotation.RabbitListener.class)
public class RabbitMqConsumerAutoConfiguration {

    @Bean
    @ConditionalOnBean({MessageRecordRepository.class, LocalTxmqProperties.class})
    public RabbitConsumerListenerAspect rabbitConsumerListenerAspect(MessageRecordRepository repository,
                                                                     LocalTxmqProperties properties) {
        return new RabbitConsumerListenerAspect(repository, properties);
    }

    @Bean
    @ConditionalOnBean(MessageRecordRepository.class)
    public RabbitConsumerRetryLocator rabbitConsumerRetryLocator(java.util.List<com.github.localtxmq.core.consumer.ConsumerRetry> list) {
        return new RabbitConsumerRetryLocator(list);
    }
}
