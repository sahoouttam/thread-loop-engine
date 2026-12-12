package com.thread.loop.engine.ingestion.dto.request;

import java.time.Instant;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotNull;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ProductViewedRequest implements EventRequest {

    @NotBlank
    private String eventId;

    @NotNull
    private Instant occurredAt;

    private String userId;

    @NotBlank
    private String anonymousId;

    @NotBlank
    private String sessionId;

    @NotBlank
    private String surface;

    @NotBlank
    private String device;

    @NotBlank
    private String itemId;

    @PositiveOrZero
    private long dwellMs;

    private String requestId;
}