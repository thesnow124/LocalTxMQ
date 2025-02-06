package com.github.localtxmq.starter.domain.factory;


import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import org.apache.rocketmq.common.message.MessageExt;

import java.time.LocalDateTime;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.24
 */
public class MessageRecordFactory {
    private MessageRecordFactory() {
    }

    /**
     * 初次消费消息时，构建消息记录
     */
    public static MessageRecord getMessageRecord(MessageExt messageExt, String topic, String tags, String keys, String body) {
        MessageRecord messageRecordEntity = new MessageRecord();
        messageRecordEntity.setMessageType(MessageType.CONSUMER.getCode());
        messageRecordEntity.setModel("");
        messageRecordEntity.setTopic(topic);
        messageRecordEntity.setTags(tags);
        messageRecordEntity.setMsgId(messageExt.getMsgId());
        messageRecordEntity.setMsgKey(keys);
        messageRecordEntity.setBody(body);
        messageRecordEntity.setStatus(EnumMessageStatus.DOING.getCode());
        messageRecordEntity.setMaxRetryTimes(5);
        messageRecordEntity.setCurrentRetryTimes(0);
        messageRecordEntity.setCreateTime(LocalDateTime.now());
        messageRecordEntity.setUpdateTime(LocalDateTime.now());
        return messageRecordEntity;
    }
}
