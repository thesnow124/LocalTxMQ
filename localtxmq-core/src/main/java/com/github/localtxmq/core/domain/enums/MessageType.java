package com.github.localtxmq.core.domain.enums;

public enum MessageType {
    PRODUCER("producer"),
    CONSUMER("consumer");

    private final String code;

    MessageType(String code) {
        this.code = code;
    }

    public String getCode() {
        return code;
    }

    public static MessageType ofCode(String code) {
        if (code == null) return null;
        for (MessageType t : values()) {
            if (t.code.equalsIgnoreCase(code)) return t;
        }
        return null;
    }
}
