package com.github.localtxmq.starter.retry;

import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import com.github.localtxmq.starter.spi.ConsumerRetryLocator;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.List;

public class ConsumerRetryTask {
    private static final Logger log = LoggerFactory.getLogger(ConsumerRetryTask.class);

    @Resource
    private MessageRecordRepository repository;

    @Resource
    private ConsumerRetryLocator locator;

    @Resource
    private LocalTxmqProperties properties;

    @Scheduled(cron = "${localtxmq.consumerRetryCron:0 */1 * * * *}")
    public void retry() {
        List<MessageRecord> list = repository.selectRetrying(EnumMessageStatus.RETRYING, MessageType.CONSUMER);
        if (list == null || list.isEmpty()) {
            log.debug("LocalTxMQ: no consumer records to retry");
            return;
        }
        for (MessageRecord r : list) {
            if (r.checkRetryTimes()) {
                r.failed();
                repository.update(r);
                continue;
            }
            try {
                var cr = locator.resolve(r);
                if (cr == null) continue;
                cr.retry(r.getBody(), r.getSpec() == null ? null : r.getSpec().getRouteKey());
                r.listener();
                r.success();
            } catch (Exception e) {
                r.listenerException(e, properties.getBusinessExceptionClass());
            }
            repository.update(r);
        }
    }
}

