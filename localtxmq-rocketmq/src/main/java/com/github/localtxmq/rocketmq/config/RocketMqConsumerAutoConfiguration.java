package com.github.localtxmq.rocketmq.config;

import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.rocketmq.consumer.ConsumerListenerAspect;
import com.github.localtxmq.rocketmq.consumer.RocketMqConsumerRetryTask;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnClass;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@AutoConfiguration
@ConditionalOnClass(RocketMQListener.class)
public class RocketMqConsumerAutoConfiguration {

    @Bean
    @ConditionalOnBean({MessageRecordRepository.class, LocalTxmqProperties.class})
    public ConsumerListenerAspect consumerListenerAspect(MessageRecordRepository repository,
                                                         LocalTxmqProperties properties) {
        return new ConsumerListenerAspect(repository, properties);
    }

    @Bean
    @ConditionalOnBean(MessageRecordRepository.class)
    public RocketConsumerRetryLocator rocketConsumerRetryLocator(java.util.List<com.github.localtxmq.core.consumer.ConsumerRetry> list) {
        return new RocketConsumerRetryLocator(list);
    }
}
