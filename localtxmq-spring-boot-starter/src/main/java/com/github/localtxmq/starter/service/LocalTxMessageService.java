package com.github.localtxmq.starter.service;

import com.github.localtxmq.core.domain.converter.MessageRecordConverter;
import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.messaging.MessageSender;
import com.github.localtxmq.core.messaging.SendCallback;
import com.github.localtxmq.core.messaging.SendOutcome;
import com.github.localtxmq.starter.config.LocalTxmqProperties;
import lombok.RequiredArgsConstructor;
import org.springframework.transaction.support.TransactionSynchronization;
import org.springframework.transaction.support.TransactionSynchronizationManager;

@RequiredArgsConstructor
public class LocalTxMessageService {

    private final MessageRecordRepository repository;
    private final MessageSender sender;
    private final LocalTxmqProperties properties;

    public void send(MessageParam param) {
        MessageRecord record = MessageRecordConverter.fromParam(param, properties.getMaxRetryTimes());
        long id = repository.save(record);
        record.setId(id);

        if (TransactionSynchronizationManager.isSynchronizationActive()) {
            TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronization() {
                @Override
                public void afterCommit() {
                    doSend(param, record);
                }
            });
        } else {
            doSend(param, record);
        }
    }

    private void doSend(MessageParam param, MessageRecord record) {
        try {
            if (param.getModel() == EnumMessageSendModel.SYNC) {
                SendOutcome outcome = sender.syncSend(param);
                record.send();
                record.dealSendOutcome(outcome);
                repository.update(record);
                return;
            }
            if (param.getModel() == EnumMessageSendModel.ONEWAY) {
                sender.onewaySend(param);
                record.send();
                record.dealSendOutcome(null);
                repository.update(record);
                return;
            }
            // ASYNC or ORDER
            SendCallback cb = (outcome, error) -> {
                if (error != null) {
                    record.sendException(error, outcome == null ? null : outcome.getMsgId());
                } else {
                    record.dealSendOutcome(outcome);
                }
                repository.update(record);
            };
            record.send();
            if (param.getModel() == EnumMessageSendModel.ORDER) {
                sender.asyncSendOrderly(param, param.getMsgKey(), cb);
            } else {
                sender.asyncSend(param, cb);
            }
        } catch (Exception ex) {
            record.sendException(ex, null);
            repository.update(record);
        }
    }
}

