package com.github.localtxmq.core.domain.converter;

import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.dto.MessageParam;
import com.github.localtxmq.core.transport.TransportSpec;

import java.time.LocalDateTime;

public final class MessageRecordConverter {

    private MessageRecordConverter() {}

    public static MessageRecord fromParam(MessageParam param, int maxRetryTimes) {
        return new MessageRecord()
                .setMessageType(MessageType.PRODUCER)
                .setModel(param.getModel())
                .setSpec(param.getSpec())
                .setMsgKey(param.getMsgKey())
                .setBody(param.getBody())
                .setStatus(EnumMessageStatus.DOING)
                .setMaxRetryTimes(maxRetryTimes)
                .setCurrentRetryTimes(0)
                .setMsgId("")
                .setCreateTime(LocalDateTime.now());
    }

    public static MessageParam toParam(MessageRecord record) {
        return new MessageParam()
                .setSpec(record.getSpec())
                .setBody(record.getBody())
                .setMsgKey(record.getMsgKey())
                .setModel(record.getModel() == null ? EnumMessageSendModel.ASYNC : record.getModel());
    }
}
