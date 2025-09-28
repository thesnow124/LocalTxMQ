package com.github.localtxmq.starter.retry;

import com.github.localtxmq.starter.config.LocalTxmqProperties;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@AutoConfiguration
@EnableScheduling
@ConditionalOnProperty(prefix = "localtxmq", name = "producerRetryEnabled", havingValue = "true")
@org.springframework.boot.autoconfigure.condition.ConditionalOnBean(com.github.localtxmq.starter.service.LocalTxMessageService.class)
public class ProducerRetryConfiguration {

    @Bean
    public ProducerRetryTask producerRetryTask() {
        return new ProducerRetryTask();
    }
}
