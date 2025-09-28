package com.github.localtxmq.rocketmq.transport;

import com.github.localtxmq.core.transport.TransportSpec;
import lombok.RequiredArgsConstructor;

@RequiredArgsConstructor
public class RocketTransportSpec implements TransportSpec {
    private final String topic;
    private final String tags;

    @Override
    public String getDestination() { return topic; }

    @Override
    public String getRouteKey() { return tags; }
}

