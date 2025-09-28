package com.github.localtxmq.starter.consumer;

import com.github.localtxmq.core.domain.model.MessageRecord;
import com.github.localtxmq.core.domain.repository.MessageRecordRepository;
import org.slf4j.Logger;

public final class ConsumptionRecorder {
    private ConsumptionRecorder() {}

    @FunctionalInterface
    public interface ProceedOperation { Object proceed() throws Throwable; }

    public static Object recordConsume(ProceedOperation proceed,
                                       MessageRecord record,
                                       MessageRecordRepository repository,
                                       String businessExceptionClass,
                                       Logger log,
                                       String beginMsg,
                                       String failMsg) throws Throwable {
        if (log != null && beginMsg != null) {
            log.info(beginMsg);
        }
        Object result;
        try {
            result = proceed.proceed();
            record.success();
        } catch (Throwable e) {
            if (log != null && failMsg != null) {
                log.error(failMsg, e.getMessage());
            }
            record.listenerException(e, businessExceptionClass);
            throw e;
        } finally {
            repository.save(record);
        }
        return result;
    }
}
