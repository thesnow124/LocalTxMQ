//package com.github.localtxmq.starter.adapter.producer;
//
//
//
//import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
//import com.github.localtxmq.starter.infrastructure.entity.MessageParam;
//import lombok.RequiredArgsConstructor;
//import lombok.extern.slf4j.Slf4j;
//import org.apache.commons.lang3.ObjectUtils;
//import org.apache.rocketmq.client.producer.SendResult;
//import org.apache.rocketmq.common.message.MessageConst;
//import org.apache.rocketmq.spring.core.RocketMQTemplate;
//import org.springframework.messaging.Message;
//import org.springframework.messaging.support.MessageBuilder;
//import org.springframework.stereotype.Component;
//
///**
// * @author gaoshuanglong
// */
//@Slf4j
//@RequiredArgsConstructor
//@Component
//public class RocketProducer {
//
//    private final RocketMQTemplate rocketMQTemplate;
//
//    private final MessageRecordRepository messageRecordRepository;
//
//    public SendResult sendMessage(MessageParam config, Long id) {
//        switch (config.getModel()) {
//            case SYNC:
//                return syncSendMessage(config);
//            case ASYNC:
//                asyncSendMessage(config, id);
//                return null;
//            case ORDER:
//                asyncSendOrderMessage(config, id);
//                return null;
//            case ONEWAY:
//                onewaySendMessage(config);
//                return null;
//            default:
//                return null;
//        }
//    }
//
//
//    /**
//     * 异步发送消息
//     */
//    public void asyncSendMessage(MessageParam config, Long id) {
//
//        Message<String> message = buildMessage(config);
//        rocketMQTemplate.asyncSend(getTopic(config), message, new SendCallbackImpl(id, messageRecordRepository));
//    }
//
//    public SendResult syncSendMessage(MessageParam config) {
//        Message<String> message = buildMessage(config);
//        return rocketMQTemplate.syncSend(getTopic(config), message);
//    }
//
//    public void onewaySendMessage(MessageParam config) {
//        Message<String> message = buildMessage(config);
//        rocketMQTemplate.sendOneWay(getTopic(config), message);
//    }
//
//
//    public void asyncSendOrderMessage(MessageParam config, Long id) {
//        Message<String> message = buildMessage(config);
//        /**
//         * 顺序队列索引
//         */
//        rocketMQTemplate.setMessageQueueSelector((messageQueues, message1, arg) -> {
//            int index = arg.hashCode();
//            int queueCount = messageQueues.size();
//            int selectedQueueIndex = index % queueCount;
//            return messageQueues.get(selectedQueueIndex);
//        });
//        rocketMQTemplate.asyncSendOrderly(getTopic(config), message, config.getMsgKey(), new SendCallbackImpl(id, messageRecordRepository));
//    }
//
//    private static String getTopic(MessageParam config) {
//        StringBuilder sb = new StringBuilder();
//        sb.append(config.getTopic());
//        if (ObjectUtils.isNotEmpty(config.getTags())) {
//            sb.append(":").append(config.getTags());
//        }
//        return sb.toString();
//    }
//
//    private static Message<String> buildMessage(MessageParam config) {
//        return MessageBuilder.withPayload(config.getBody())
//                .setHeader(MessageConst.PROPERTY_KEYS, config.getMsgKey())
//                .build();
//    }
//
//}
