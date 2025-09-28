package com.github.localtxmq.rabbitmq.transport;

import com.github.localtxmq.core.transport.TransportSpec;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public class RabbitTransportSpec implements TransportSpec {
    private final String exchange;
    private final String routingKey;
    private final String queue; // optional

    @Override
    public String getDestination() { return exchange; }

    @Override
    public String getRouteKey() { return routingKey; }

    @Override
    public String getQueue() { return queue; }
}

