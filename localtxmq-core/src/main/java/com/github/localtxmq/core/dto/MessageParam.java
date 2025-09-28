package com.github.localtxmq.core.dto;

import com.github.localtxmq.core.domain.enums.EnumMessageSendModel;
import com.github.localtxmq.core.transport.TransportSpec;
import lombok.Data;
import lombok.experimental.Accessors;

import java.io.Serializable;

@Data
@Accessors(chain = true)
public class MessageParam implements Serializable {
    private TransportSpec spec;
    private String body;
    private String msgKey;
    private EnumMessageSendModel model = EnumMessageSendModel.ASYNC;
}
