package com.github.localtxmq.starter.spi;

import com.github.localtxmq.core.consumer.ConsumerRetry;
import com.github.localtxmq.core.domain.model.MessageRecord;

public interface ConsumerRetryLocator {
    ConsumerRetry resolve(MessageRecord record);
}

