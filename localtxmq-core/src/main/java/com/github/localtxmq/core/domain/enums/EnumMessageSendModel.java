package com.github.localtxmq.core.domain.enums;

import java.util.Arrays;

public enum EnumMessageSendModel {
    SYNC("SYNC"),
    ASYNC("ASYNC"),
    ONEWAY("ONEWAY"),
    ORDER("ORDER");

    private final String code;

    EnumMessageSendModel(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    public static EnumMessageSendModel ofCode(String code) {
        if (code == null) return null;
        return Arrays.stream(values())
                .filter(e -> e.code.equalsIgnoreCase(code))
                .findFirst()
                .orElse(null);
    }
}

