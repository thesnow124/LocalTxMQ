package com.github.localtxmq.starter.domain.enums;

import lombok.AllArgsConstructor;
import lombok.Getter;

/**
 * @ClassDescription:
 * @author: long.gao
 * @date: 2024.12.23
 */
@Getter
@AllArgsConstructor
public enum MessageType {

    /**
     * 消息类型
     */
    PRODUCER("PRODUCER"),
    CONSUMER("CONSUMER");


    private final String code;

}
