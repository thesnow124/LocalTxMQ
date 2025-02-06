package com.github.localtxmq.starter.adapter.consumer;

import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.common.message.MessageExt;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.apache.rocketmq.spring.core.RocketMQListener;
import org.springframework.stereotype.Component;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.11.20
 */
@Slf4j
@Component
@RocketMQMessageListener(
        topic = "topic",
        consumerGroup = "topic_cg")
@RequiredArgsConstructor
public class TestListener implements RocketMQListener<MessageExt> , ConsumerRetryInterface {

    @Override
    public void onMessage(MessageExt message) {
        String tags = message.getTags();
        String body = new String(message.getBody());
        retry(body,tags);
    }

    @Override
    public void retry(String body, String tags) {
//        if (!"BMS_EXPENSE_PAY_MANUAL_TEST".equals(tags)) {
//            throw BusinessException.get("this is BusinessException");
//        }
    }

}
