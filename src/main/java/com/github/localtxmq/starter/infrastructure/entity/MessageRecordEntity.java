package com.github.localtxmq.starter.infrastructure.entity;

import lombok.Data;
import lombok.experimental.Accessors;

import java.io.Serializable;
import java.time.LocalDateTime;

/**
 * @author gaoshuanglong
 */
@Data
@Accessors(chain = true)
public class MessageRecordEntity implements Serializable {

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
    private Integer maxRetryTimes = -1;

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

}
