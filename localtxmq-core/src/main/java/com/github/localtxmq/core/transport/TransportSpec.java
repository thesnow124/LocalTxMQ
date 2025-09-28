package com.github.localtxmq.core.transport;

public interface TransportSpec {
    String getDestination();
    String getRouteKey();
    default String getQueue() { return null; }
}

