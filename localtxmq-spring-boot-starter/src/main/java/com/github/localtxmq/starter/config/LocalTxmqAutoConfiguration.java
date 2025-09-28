package com.github.localtxmq.starter.config;

import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.starter.repository.DefaultMessageRecordJdbcRepository;
import com.github.localtxmq.starter.service.LocalTxMessageService;
import org.springframework.boot.autoconfigure.AutoConfiguration;
import org.springframework.boot.autoconfigure.condition.ConditionalOnBean;
import org.springframework.boot.autoconfigure.condition.ConditionalOnMissingBean;
import org.springframework.boot.context.properties.EnableConfigurationProperties;
import org.springframework.context.annotation.Bean;
import org.springframework.jdbc.core.namedparam.NamedParameterJdbcTemplate;

@AutoConfiguration
@EnableConfigurationProperties(LocalTxmqProperties.class)
public class LocalTxmqAutoConfiguration {

    @Bean
    @ConditionalOnMissingBean(MessageRecordRepository.class)
    public MessageRecordRepository messageRecordRepository(NamedParameterJdbcTemplate jdbcTemplate,
                                                          LocalTxmqProperties properties) {
        return new DefaultMessageRecordJdbcRepository(jdbcTemplate, properties);
    }

    @Bean
    @ConditionalOnBean(MessageSender.class)
    @ConditionalOnMissingBean(LocalTxMessageService.class)
    public LocalTxMessageService localTxMessageService(MessageRecordRepository repository,
                                                       MessageSender messageSender,
                                                       LocalTxmqProperties properties) {
        return new LocalTxMessageService(repository, messageSender, properties);
    }
}

