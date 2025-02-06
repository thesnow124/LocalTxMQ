package com.github.localtxmq.starter.adapter.task;

import com.github.localtxmq.starter.adapter.consumer.ConsumerRetryInterface;
import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import com.github.localtxmq.starter.domain.model.MessageRecord;
import com.github.localtxmq.starter.domain.repository.MessageRecordRepository;
import lombok.RequiredArgsConstructor;
import lombok.extern.slf4j.Slf4j;
import org.apache.rocketmq.spring.annotation.RocketMQMessageListener;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Component;
import org.springframework.util.CollectionUtils;

import java.util.HashMap;
import java.util.List;
import java.util.Objects;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.19
 */
@Slf4j
@RequiredArgsConstructor
@Component
public class ConsumerRetryTask {
    private final MessageRecordRepository messageRecordRepository;

    private final List<ConsumerRetryInterface> consumerRetryList;

    @Value("${business-exception-class:com.imile.common.exception.BusinessException}")
    private String businessExceptionClass;

    private static final HashMap<String, ConsumerRetryInterface> CONSUMER_RETRY_MAP = new HashMap<>(16);

    private void initConsumerRetryMap() {
        if (!CONSUMER_RETRY_MAP.isEmpty()) {
            return;
        }
        consumerRetryList.stream()
                .filter(ConsumerRetryInterface::isRetry)
                .forEach(consumerRetry -> {
                            Class<? extends ConsumerRetryInterface> aClass = consumerRetry.getClass();
                            RocketMQMessageListener declaredAnnotation = aClass.getDeclaredAnnotation(RocketMQMessageListener.class);
                            if (Objects.isNull(declaredAnnotation)) {
                                return;
                            }
                            String topic = declaredAnnotation.topic();
                            CONSUMER_RETRY_MAP.put(topic, consumerRetry);
                        }
                );
    }

    public void consumerRetry() {
        List<MessageRecord> recordEntities = getNeedRetryList();
        if (CollectionUtils.isEmpty(recordEntities)) {
            log.info("【rocketMQ】重试消息,无任何需要重试的数据");
            return ;
        }
        initConsumerRetryMap();
        doRetry(recordEntities);
    }

    private List<MessageRecord> getNeedRetryList() {
        // 查询需要重试的消息
        return messageRecordRepository.selectRetrying(EnumMessageStatus.RETRYING, MessageType.CONSUMER);
    }

    private void doRetry(List<MessageRecord> recordEntities) {
        // 匹配重试消息
        recordEntities.forEach(recordEntity -> {
            if (recordEntity.checkRetryTimes()){
                recordEntity.failed();
                messageRecordRepository.update(recordEntity);
                //自定义消息通知
                return;
            }
            try {
                ConsumerRetryInterface consumerRetryInterface = CONSUMER_RETRY_MAP.get(recordEntity.getTopic());
                if (Objects.isNull(consumerRetryInterface)) {
                    return;
                }
                consumerRetryInterface.retry(recordEntity.getBody(), recordEntity.getTags());
                recordEntity.listener();
                recordEntity.success();
            } catch (Exception e) {
                recordEntity.listenerException(e, businessExceptionClass);
            }
            messageRecordRepository.update(recordEntity);
        });
    }


}
