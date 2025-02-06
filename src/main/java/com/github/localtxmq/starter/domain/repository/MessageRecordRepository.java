package com.github.localtxmq.starter.domain.repository;

import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;

import java.util.List;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.24
 */
public interface MessageRecordRepository {

    /**
     * 保存消息记录
     * @param messageRecord    消息记录
     * @return id
     */
    long save(MessageRecord messageRecord);

    /**
     * 更新消息记录
     * @param messageRecord 消息记录
     * @return id
     */
    long update(MessageRecord messageRecord);

    /**
     * 查询重试中的消息记录
     * @param enumMessageStatus 状态
     * @param messageType  消息类型
     * @return 重试中的消息记录
     */
    List<MessageRecord> selectRetrying(EnumMessageStatus enumMessageStatus, MessageType messageType);

    /**
     * 根据id查询消息记录
     * @param id id
     * @return 消息记录
     */
    MessageRecord selectById(Long id);

}
