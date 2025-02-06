package com.github.localtxmq.starter.infrastructure.converter;



import com.github.localtxmq.starter.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.infrastructure.entity.MessageParam;
import com.github.localtxmq.starter.infrastructure.entity.MessageRecordEntity;

import java.time.LocalDateTime;

/**
 * @author gaoshuanglong
 */
public class MessageRecordConverter {


    private MessageRecordConverter() {
    }


    /**
     * 将 MessageRecord 转换为 MessageRecordEntity
     *
     * @param record 消息记录
     * @return 转换后的 MessageRecordEntity
     */
    public static MessageRecordEntity convertToEntity(MessageRecord record) {
        return new MessageRecordEntity()
                .setId(record.getId())
                .setMessageType(record.getMessageType())
                .setModel(record.getModel())
                .setTopic(record.getTopic())
                .setTags(record.getTags())
                .setMsgKey(record.getMsgKey())
                .setMsgId(record.getMsgId())
                .setBody(record.getBody())
                .setErrorMsg(record.getErrorMsg())
                .setStatus(record.getStatus())
                .setMaxRetryTimes(record.getMaxRetryTimes())
                .setCurrentRetryTimes(record.getCurrentRetryTimes())
                .setCreateTime(record.getCreateTime())
                .setUpdateTime(record.getUpdateTime());
    }

    /**
     * 将 MessageRecordEntity 转换为 MessageRecord
     *
     * @param entity 消息记录实体
     * @return 转换后的 MessageRecord
     */
    public static MessageRecord convertToRecord(MessageRecordEntity entity) {
        return new MessageRecord()
                .setId(entity.getId())
                .setMessageType(entity.getMessageType())
                .setModel(entity.getModel())
                .setTopic(entity.getTopic())
                .setTags(entity.getTags())
                .setMsgKey(entity.getMsgKey())
                .setBody(entity.getBody())
                .setErrorMsg(entity.getErrorMsg())
                .setStatus(entity.getStatus())
                .setMaxRetryTimes(entity.getMaxRetryTimes())
                .setCurrentRetryTimes(entity.getCurrentRetryTimes())
                .setCreateTime(entity.getCreateTime())
                .setUpdateTime(entity.getUpdateTime());
    }


    /**
     * 将 MessageParam 和 maxRetryTimes 转换为 MessageRecordEntity
     *
     * @param param          消息参数
     * @param maxRetryTimes  最大重试次数
     * @return 转换后的 MessageRecordEntity
     */
    public static MessageRecord convertToEntity(MessageParam param, Integer maxRetryTimes) {
        return new MessageRecord()
                .setMessageType(MessageType.PRODUCER.getCode())
                .setModel(param.getModel().getCode())
                .setTopic(param.getTopic())
                .setTags(param.getTags())
                .setMsgKey(param.getMsgKey())
                .setBody(param.getBody())
                .setStatus(EnumMessageStatus.DOING.getCode())
                .setMaxRetryTimes(maxRetryTimes)
                .setCurrentRetryTimes(0)
                .setMsgId("")
                .setCreateTime(LocalDateTime.now());
    }

    public static MessageParam convertToMessageParam(MessageRecord entity) {
        return new MessageParam()
                .setTopic(entity.getTopic())
                .setTags(entity.getTags())
                .setBody(entity.getBody())
                .setMsgKey(entity.getMsgKey())
                .setModel(EnumMessageSendModel.getMessageSendModel(entity.getModel()));
    }
}
