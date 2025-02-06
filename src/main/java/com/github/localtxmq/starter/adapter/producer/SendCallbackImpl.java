package com.github.localtxmq.starter.adapter.producer;


import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
import lombok.AllArgsConstructor;
import org.apache.rocketmq.client.producer.SendCallback;
import org.apache.rocketmq.client.producer.SendResult;

import java.util.Objects;


/**
 * @author gaoshuanglong
 */
@AllArgsConstructor
public class SendCallbackImpl implements SendCallback {
    private Long id;


    private MessageRecordRepository messageRecordRepository;


    @Override
    public void onSuccess(SendResult sendResult) {
        //根据id 查询本地消息表
        MessageRecord messageRecordEntity = messageRecordRepository.selectById(id);
        if (Objects.isNull(messageRecordEntity)) {
            return;
        }
        messageRecordEntity.dealSendResult(sendResult);
        messageRecordRepository.update(messageRecordEntity);
    }

    @Override
    public void onException(Throwable e) {
        //根据id 查询本地消息表
        MessageRecord messageRecordEntity = messageRecordRepository.selectById(id);
        if (Objects.isNull(messageRecordEntity)) {
            return;
        }
        messageRecordEntity.sendException(e, messageRecordEntity.getMsgId());
        messageRecordRepository.update(messageRecordEntity);
    }

}
