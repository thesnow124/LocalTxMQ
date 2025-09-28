package com.github.localtxmq.core.messaging;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class SendOutcome {
    private boolean success;
    private String msgId;
    private String errorMessage;
}

