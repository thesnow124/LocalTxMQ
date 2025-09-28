package com.github.localtxmq.rabbitmq.config;

import lombok.Data;
import org.springframework.boot.context.properties.ConfigurationProperties;

@Data
@ConfigurationProperties(prefix = "localtxmq.rabbit")
public class LocalTxmqRabbitProperties {
    /**
     * Await time for publisher confirm/return in syncSend (ms).
     */
    private long confirmTimeoutMs = 5000;

    /**
     * Consider returned (unroutable) messages as failure when using confirms.
     * Requires app to enable returns: spring.rabbitmq.publisher-returns=true and template.mandatory=true
     */
    private boolean useReturnsCheck = true;
}

