package com.github.localtxmq.starter.domain.enums;

import lombok.Getter;
import org.apache.commons.lang3.StringUtils;

/**
 * @author gaoshuanglong
 */

@Getter
public enum EnumMessageSendModel {

    /**
     * 同步发送，发送消息后当前线程需要等待mq的结果
     */
    SYNC("SYNC", "同步发送，发送消息后当前线程需要等待mq的结果"),
    ASYNC("ASYNC", "异步发送，发送消息后当前线程结束，在异步线程接受broker的结果"),
    ONEWAY("ONEWAY", "单向发送，发送消息后不需要等broker的结果"),
    ORDER("ORDER", "顺序发送，发送消息后当前线程结束，在异步线程接受broker的结果");


    private final String code;
    private final String name;

    EnumMessageSendModel(String code, String name) {
        this.code = code;
        this.name = name;
    }

    public static EnumMessageSendModel getMessageSendModel(String code) {
        if (StringUtils.isBlank(code)) {
            return ASYNC;
        }
        switch (code) {
            case "SYNC":
                return SYNC;
            case "ONEWAY":
                return ONEWAY;
            default:
                return ASYNC;
        }
    }

}
