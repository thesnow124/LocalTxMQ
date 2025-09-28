package com.github.localtxmq.core.domain.repository;

import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.domain.model.MessageRecord;

import java.util.List;

public interface MessageRecordRepository {
    long save(MessageRecord record);
    long update(MessageRecord record);
    List<MessageRecord> selectRetrying(EnumMessageStatus status, MessageType type);
    MessageRecord selectById(Long id);
}

