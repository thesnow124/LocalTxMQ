package com.github.localtxmq.starter.domain.model;

import com.github.localtxmq.starter.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.starter.domain.enums.EnumMessageStatus;
import com.github.localtxmq.starter.domain.enums.MessageType;
import lombok.Data;
import lombok.experimental.Accessors;
import org.apache.rocketmq.client.producer.SendResult;
import org.apache.rocketmq.client.producer.SendStatus;
import org.springframework.beans.factory.annotation.Value;

import java.io.Serializable;
import java.time.LocalDateTime;
import java.util.Objects;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.24
 */
@Data
@Accessors(chain = true)
public class MessageRecord implements Serializable {

    /**
     * 主键id
     */
    private Long id;

    /**
     * 消息类型：producer,consumer
     */
    private String messageType;


    /**
     * 消息模式：SYNC，ASYNC，ONEWAY
     */
    private String model;

    /**
     * topic (映射为服务名称)
     */
    private String topic;

    /**
     * tag (映射为业务动作)
     */
    private String tags;

    /**
     * 消息id
     */
    private String msgId;

    /**
     * 消息key
     */
    private String msgKey;

    /**
     * 消息内容
     */
    private String body;

    /**
     * 异常信息
     */
    private String errorMsg;

    /**
     * 发送状态  0:发送中  1:重试中  2:发送失败  3:发送成功
     */
    private Integer status;

    /**
     * 最大重试次数 -1无限重试
     */
    private Integer maxRetryTimes ;

    /**
     * 当前重试次数
     */
    private Integer currentRetryTimes;

    /**
     * 创建时间
     */
    private LocalDateTime createTime;

    /**
     * 修改时间
     */
    private LocalDateTime updateTime;

    public void send() {
        this.currentRetryTimes++;
    }

    public void listener() {
        this.currentRetryTimes++;
    }

    public void dealSendResult(SendResult sendResult) {
        if (!Objects.equals(this.messageType, MessageType.PRODUCER.getCode())) {
            return;
        }
        if (Objects.isNull(sendResult)) {
            if (Objects.equals(this.getModel(), EnumMessageSendModel.ONEWAY.getCode())) {
                this.setStatus(EnumMessageStatus.SUCCESS.getCode());
            } else {
                this.setStatus(EnumMessageStatus.FAILED.getCode());
            }
            return;
        }
        this.msgId = sendResult.getMsgId();
        if (Objects.equals(sendResult.getSendStatus(), SendStatus.SEND_OK)) {
            success();
        } else {
            failed();
        }
    }

    public void sendException(Throwable e, String msgId) {
        failed();
        this.msgId = msgId;
        this.errorMsg = e.getMessage();
    }


    @Value("${business-exception-class:com.imile.common.exception.BusinessException}")
    private String businessExceptionClass;

    public void listenerException(Throwable e, String businessExceptionClass) {
        this.errorMsg = e.getMessage();
        Class<? extends Throwable> successExceptionType = null;
        try {
            successExceptionType = Class.forName(businessExceptionClass).asSubclass(Throwable.class);
        } catch (ClassNotFoundException e1) {
            e1.printStackTrace();
        }
        if (Objects.nonNull(successExceptionType) && successExceptionType.isInstance(e)) {
            success();
        } else {
            failed();
        }
    }


    /**
     * 检查自己是否超过最大重试次数
     */
    public boolean checkRetryTimes() {
        return this.currentRetryTimes >= this.maxRetryTimes;
    }


    public void success() {
        this.status = EnumMessageStatus.SUCCESS.getCode();
    }

    /**
     * 发送失败时，如果重试次数小于最大重试次数，则更新为重试中，否则更新为发送失败
     */
    public void failed() {
        if (this.currentRetryTimes < this.maxRetryTimes) {
            this.status = EnumMessageStatus.RETRYING.getCode();
            return;
        }
        this.status = EnumMessageStatus.FAILED.getCode();
    }

}
