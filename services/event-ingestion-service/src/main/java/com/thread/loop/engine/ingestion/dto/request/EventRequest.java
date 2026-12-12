package com.thread.loop.engine.ingestion.dto.request;

import java.time.Instant;

public interface EventRequest {

    String eventId();
    Instant occurredAt();
    String userId();
    String anonymousId();
    String sessionId();
    String surface();
    String device();

    default String resolvedEventId() {
        return (eventId() == null || eventId().isBlank())
            ? UUID.randomUUID().toString()
            : eventId();
    }
}