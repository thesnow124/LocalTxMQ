package com.github.localtxmq.starter.retry;

import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.core.domain.converter.MessageRecordConverter;
import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.starter.service.LocalTxMessageService;
import jakarta.annotation.Resource;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.scheduling.annotation.Scheduled;

import java.util.List;

public class ProducerRetryTask {

    private static final Logger log = LoggerFactory.getLogger(ProducerRetryTask.class);

    @Resource
    private MessageRecordRepository repository;
    @Resource
    private LocalTxMessageService messageService;

    @Scheduled(cron = "${localtxmq.producerRetryCron:0 */1 * * * *}")
    public void retry() {
        List<MessageRecord> records = repository.selectRetrying(EnumMessageStatus.RETRYING, MessageType.PRODUCER);
        if (records == null || records.isEmpty()) {
            log.debug("LocalTxMQ: no producer records to retry");
            return;
        }
        for (MessageRecord record : records) {
            if (record.checkRetryTimes()) {
                record.failed();
                repository.update(record);
                continue;
            }
            MessageParam param = MessageRecordConverter.toParam(record);
            log.info("LocalTxMQ: retry sending msgKey={} id={}", record.getMsgKey(), record.getId());
            messageService.send(param);
        }
    }
}

