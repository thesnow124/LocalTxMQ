package com.github.localtxmq.starter.retry;

import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import com.github.localtxmq.starter.spi.ConsumerRetryLocator;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnProperty;
import org.springframework.context.annotation.Bean;
import org.springframework.scheduling.annotation.EnableScheduling;

@AutoConfiguration
@EnableScheduling
@ConditionalOnProperty(prefix = "localtxmq", name = "consumerRetryEnabled", havingValue = "true")
@ConditionalOnBean({MessageRecordRepository.class, ConsumerRetryLocator.class})
public class ConsumerRetryConfiguration {

    @Bean
    public ConsumerRetryTask consumerRetryTask() {
        return new ConsumerRetryTask();
    }
}

