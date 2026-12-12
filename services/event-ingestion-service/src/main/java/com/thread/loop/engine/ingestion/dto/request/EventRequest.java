package com.thread.loop.engine.ingestion.dto.request;

import java.time.Instant;

import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
        @JsonSubTypes.Type(value = ProductViewedRequest.class, name = "PRODUCT_VIEWED"),
        @JsonSubTypes.Type(value = ImpressionServedRequest.class, name = "IMPRESSION_SERVED")
})
public interface EventRequest {

    String getEventId();

    Instant getOccurredAt();

    String getUserId();

    String getAnonymousId();

    String getSessionId();

    String getSurface();

    String getDevice();
}