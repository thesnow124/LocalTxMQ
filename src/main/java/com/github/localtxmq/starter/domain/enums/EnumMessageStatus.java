package com.github.localtxmq.starter.domain.enums;

import lombok.Getter;

/**
 * 消息状态枚举
 * @author gaoshuanglong
 */
@Getter
public enum EnumMessageStatus {

    /**
     * 执行中
     */
    DOING(0, "执行中"),
    RETRYING(1, "重试中"),
    FAILED(2, "失败"),
    SUCCESS(3, "成功"),
    ;

    private final Integer code;
    private final String name;

    EnumMessageStatus(Integer code, String name) {
        this.code = code;
        this.name = name;
    }

}
