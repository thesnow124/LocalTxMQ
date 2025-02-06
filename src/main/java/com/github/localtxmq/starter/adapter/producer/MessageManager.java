package com.github.localtxmq.starter.adapter.producer;

import com.alibaba.fastjson.JSON;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.infrastructure.converter.MessageRecordConverter;
import com.github.localtxmq.starter.infrastructure.entity.MessageParam;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.commons.lang3.ObjectUtils;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.common.message.MessageConst;
import org.apache.rocketmq.spring.core.RocketMQTemplate;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;
import org.springframework.transaction.support.TransactionSynchronizationAdapter;
import org.springframework.transaction.support.TransactionSynchronizationManager;

import java.util.Optional;


/**
 * @author gaoshuanglong
 */
@Slf4j
@RequiredArgsConstructor
@Component
public class MessageManager {
    private final RocketMQTemplate rocketMQTemplate;

    private final MessageRecordRepository messageRecordRepository;

    public void sendMessage(MessageParam messageParam) {
        if (!TransactionSynchronizationManager.isSynchronizationActive()) {
            this.doSend(messageParam);
            return;
        }
        TransactionSynchronizationManager.registerSynchronization(new TransactionSynchronizationAdapter() {
            @Override
            public void afterCommit() {
                doSend(messageParam);
            }
        });
        log.info("【rocketMQ】发送消息,msgKey:{},初始化完成", messageParam.getMsgKey());
    }

    private void doSend(MessageParam param) {
        MessageRecord entity = addDbData(param);
        sendMessageCommon(param, entity);
    }

    private MessageRecord addDbData(MessageParam param) {
        MessageRecord entity = MessageRecordConverter.convertToEntity(param, 5);
        long pkId = messageRecordRepository.save(entity);
        entity.setId(pkId);
        log.info("【rocketMQ】发送消息,msgKey:{},主键id:{},落库完成", param.getMsgKey(), pkId);
        return entity;
    }


    /**
     * 把重试发送和正常发送写进一个入口里，减少对外暴露的api
     * @param param
     * @param entity
     */
    public void sendMessageCommon(MessageParam param, MessageRecord entity) {
        SendResult sendResult = null;
        try {
            log.info("【rocketMQ】,msgKey:{},请求参数:{}", param.getMsgKey(), JSON.toJSONString(param));
            sendResult = this.sendMessage(param, entity.getId());
            entity.send();
            entity.dealSendResult(sendResult);
            log.info("【rocketMQ】,msgKey:{},消息ID:{},发送成功", param.getMsgKey(), Optional.ofNullable(sendResult)
                    .map(SendResult::getMsgId)
                    .orElse(""));
        } catch (Exception e) {
            e.printStackTrace();
            String msgId = Optional.ofNullable(sendResult)
                    .map(SendResult::getMsgId)
                    .orElse("");
            entity.sendException(e, msgId);
            log.error("【rocketMQ】发送消息失败,msgKey:{},异常原因:{}", param.getMsgKey(), e.getMessage());
        }
        messageRecordRepository.update(entity);
    }



    public SendResult sendMessage(MessageParam config, Long id) {
        switch (config.getModel()) {
            case SYNC:
                return syncSendMessage(config);
            case ASYNC:
                asyncSendMessage(config, id);
                return null;
            case ORDER:
                asyncSendOrderMessage(config, id);
                return null;
            case ONEWAY:
                onewaySendMessage(config);
                return null;
            default:
                return null;
        }
    }


    /**
     * 异步发送消息
     */
    public void asyncSendMessage(MessageParam config, Long id) {

        Message<String> message = buildMessage(config);
        rocketMQTemplate.asyncSend(getTopic(config), message, new SendCallbackImpl(id, messageRecordRepository));
    }

    public SendResult syncSendMessage(MessageParam config) {
        Message<String> message = buildMessage(config);
        return rocketMQTemplate.syncSend(getTopic(config), message);
    }

    public void onewaySendMessage(MessageParam config) {
        Message<String> message = buildMessage(config);
        rocketMQTemplate.sendOneWay(getTopic(config), message);
    }


    public void asyncSendOrderMessage(MessageParam config, Long id) {
        Message<String> message = buildMessage(config);
        /**
         * 顺序队列索引
         */
        rocketMQTemplate.setMessageQueueSelector((messageQueues, message1, arg) -> {
            int index = arg.hashCode();
            int queueCount = messageQueues.size();
            int selectedQueueIndex = index % queueCount;
            return messageQueues.get(selectedQueueIndex);
        });
        rocketMQTemplate.asyncSendOrderly(getTopic(config), message, config.getMsgKey(), new SendCallbackImpl(id, messageRecordRepository));
    }

    private static String getTopic(MessageParam config) {
        StringBuilder sb = new StringBuilder();
        sb.append(config.getTopic());
        if (ObjectUtils.isNotEmpty(config.getTags())) {
            sb.append(":").append(config.getTags());
        }
        return sb.toString();
    }

    private static Message<String> buildMessage(MessageParam config) {
        return MessageBuilder.withPayload(config.getBody())
                .setHeader(MessageConst.PROPERTY_KEYS, config.getMsgKey())
                .build();
    }

}
