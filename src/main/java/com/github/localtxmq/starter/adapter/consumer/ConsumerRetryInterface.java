package com.github.localtxmq.starter.adapter.consumer;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.19
 */
public interface ConsumerRetryInterface {

    /**
     * 重试
     *
     * @param body 消息体
     */
    void retry(String body, String tags);



    /**
     * 是否走重试
     *
     * @return 是
     */
    default boolean isRetry() {
        return true;
    }

}
