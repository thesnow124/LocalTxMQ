package com.github.localtxmq.starter.adapter.task;

import com.github.localtxmq.starter.adapter.producer.MessageManager;
import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
import com.github.localtxmq.starter.infrastructure.converter.MessageRecordConverter;
import com.github.localtxmq.starter.infrastructure.entity.MessageParam;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;

import java.util.List;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.19
 */
@Slf4j
@RequiredArgsConstructor
@Component
public class ProducerRetryTask {

    private final MessageRecordRepository messageRecordRepository;

    private final MessageManager messageManager;

    public void producerRetry() {
        //查询最近的数据
        //生产者类型；状态为重试中；
        List<MessageRecord> recordEntities = messageRecordRepository.selectRetrying(EnumMessageStatus.RETRYING, MessageType.PRODUCER);

        if (CollectionUtils.isEmpty(recordEntities)) {
            log.info("【rocketMQ】重试消息,无任何需要重试的数据");
            return;
        }
        recordEntities.forEach(entity -> {
            if (entity.checkRetryTimes()){
                entity.failed();
                messageRecordRepository.update(entity);
                //自定义消息通知
                return;
            }
            log.info("【rocketMQ】重试消息,msgKey:{},开始重试", entity.getMsgKey());
            MessageParam messageParam = MessageRecordConverter.convertToMessageParam(entity);
            messageManager.sendMessageCommon(messageParam, entity);
            log.info("【rocketMQ】重试消息,msgKey:{},重试完成", entity.getMsgKey());
        });

    }

}
