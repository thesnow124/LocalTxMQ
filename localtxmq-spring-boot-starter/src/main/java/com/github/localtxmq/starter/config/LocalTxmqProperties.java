package com.github.localtxmq.starter.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties(prefix = "localtxmq")
public class LocalTxmqProperties {

    /**
     * 本地消息表表名
     */
    private String tableName = "message_record";

    /**
     * 默认最大重试次数（生产侧）
     */
    private int maxRetryTimes = 5;

    /**
     * 业务标记为成功的异常类（可选，全限定名）
     */
    private String businessExceptionClass = "";

    /**
     * 生产侧重试任务开关
     */
    private boolean producerRetryEnabled = false;

    /**
     * 生产侧重试任务 Cron 表达式
     */
    private String producerRetryCron = "0 */1 * * * *"; // 每分钟

    /**
     * 消费侧重试任务开关
     */
    private boolean consumerRetryEnabled = false;

    /**
     * 消费侧重试任务 Cron 表达式
     */
    private String consumerRetryCron = "0 */1 * * * *"; // 每分钟
}
