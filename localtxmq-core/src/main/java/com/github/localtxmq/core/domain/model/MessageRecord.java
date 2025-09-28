package com.github.localtxmq.core.domain.model;

import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.domain.enums.EnumMessageStatus;
import com.github.localtxmq.core.domain.enums.MessageType;
import com.github.localtxmq.core.messaging.SendOutcome;
import com.github.localtxmq.core.transport.TransportSpec;
import lombok.Data;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Objects;

@Data
@Accessors(chain = true)
public class MessageRecord implements Serializable {
    private Long id;
    private MessageType messageType;   // PRODUCER / CONSUMER
    private EnumMessageSendModel model;         // SYNC/ASYNC/ORDER/ONEWAY
    private TransportSpec spec;        // destination/routeKey/queue
    private String msgId;
    private String msgKey;
    private String body;
    private String errorMsg;
    private EnumMessageStatus status;       // DOING/RETRYING/FAILED/SUCCESS
    private Integer maxRetryTimes = -1;
    private Integer currentRetryTimes = 0;
    private LocalDateTime createTime;
    private LocalDateTime updateTime;

    public void send() {
        this.currentRetryTimes++;
    }

    public void listener() {
        this.currentRetryTimes++;
    }

    public void dealSendOutcome(SendOutcome outcome) {
        if (this.messageType != MessageType.PRODUCER) {
            return;
        }
        if (outcome == null) {
            if (this.model == EnumMessageSendModel.ONEWAY) {
                this.status = EnumMessageStatus.SUCCESS;
            } else {
                this.status = EnumMessageStatus.FAILED;
            }
            return;
        }
        this.msgId = outcome.getMsgId();
        if (outcome.isSuccess()) {
            success();
        } else {
            failed();
            this.errorMsg = outcome.getErrorMessage();
        }
    }

    public void sendException(Throwable e, String msgId) {
        failed();
        this.msgId = msgId;
        this.errorMsg = e == null ? null : e.getMessage();
    }

    public void listenerException(Throwable e, String businessExceptionClass) {
        this.errorMsg = e == null ? null : e.getMessage();
        Class<? extends Throwable> successExceptionType = null;
        try {
            if (businessExceptionClass != null && !businessExceptionClass.isEmpty()) {
                successExceptionType = Class.forName(businessExceptionClass).asSubclass(Throwable.class);
            }
        } catch (ClassNotFoundException ignored) {
        }
        if (successExceptionType != null && e != null && successExceptionType.isInstance(e)) {
            success();
        } else {
            failed();
        }
    }

    public boolean checkRetryTimes() {
        return this.maxRetryTimes != null && this.currentRetryTimes != null
                && this.currentRetryTimes >= this.maxRetryTimes;
    }

    public void success() {
        this.status = EnumMessageStatus.SUCCESS;
    }

    public void failed() {
        if (this.maxRetryTimes != null && this.currentRetryTimes != null
                && this.currentRetryTimes < this.maxRetryTimes) {
            this.status = EnumMessageStatus.RETRYING;
            return;
        }
        this.status = EnumMessageStatus.FAILED;
    }
}
