package com.github.localtxmq.core.domain.enums;

public enum EnumMessageStatus {
    DOING(0),
    RETRYING(1),
    FAILED(2),
    SUCCESS(3);

    private final int code;

    EnumMessageStatus(int code) {
        this.code = code;
    }

    public int getCode() {
        return code;
    }

    public static EnumMessageStatus ofCode(int code) {
        for (EnumMessageStatus s : values()) {
            if (s.code == code) return s;
        }
        return null;
    }
}
