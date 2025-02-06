package com.github.localtxmq.starter.infrastructure.repository;


import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.infrastructure.converter.MessageRecordConverter;
import com.github.localtxmq.starter.infrastructure.entity.MessageRecordEntity;
import com.github.localtxmq.starter.infrastructure.mapper.DefaultMessageMapper;
import lombok.RequiredArgsConstructor;
import org.springframework.stereotype.Component;

import java.util.List;
import java.util.stream.Collectors;

import static com.github.localtxmq.starter.infrastructure.converter.MessageRecordConverter.convertToEntity;


/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.24
 */
@Component
@RequiredArgsConstructor
public class MessageRecordRepositoryImpl implements MessageRecordRepository {

    private final DefaultMessageMapper defaultMessageMapper;

    @Override
    public long save(MessageRecord o) {
        MessageRecordEntity messageRecordEntity = convertToEntity(o);
        return defaultMessageMapper.save(messageRecordEntity);
    }

    @Override
    public long update(MessageRecord o) {
        MessageRecordEntity messageRecordEntity = convertToEntity(o);
        return defaultMessageMapper.update(messageRecordEntity);
    }

    @Override
    public List<MessageRecord> selectRetrying(EnumMessageStatus enumMessageStatus, MessageType messageType) {
        MessageRecordEntity messageRecordEntity = new MessageRecordEntity()
                .setStatus(enumMessageStatus.getCode())
                .setMessageType(messageType.getCode());
        List<MessageRecordEntity> messageRecordEntities = defaultMessageMapper.selectRetrying(messageRecordEntity);
        return messageRecordEntities.stream()
                .map(MessageRecordConverter::convertToRecord)
                .collect(Collectors.toList());
    }

    @Override
    public MessageRecord selectById(Long id) {
        MessageRecordEntity messageRecordEntity = defaultMessageMapper.selectById(id);
        return MessageRecordConverter.convertToRecord(messageRecordEntity);
    }
}
