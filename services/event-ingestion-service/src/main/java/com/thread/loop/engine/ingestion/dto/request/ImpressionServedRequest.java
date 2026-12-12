package com.thread.loop.engine.ingestion.dto.request;

import java.time.Instant;
import java.util.List;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.NotNull;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ImpressionServedRequest implements EventRequest {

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
    private String requestId;

    @NotBlank
    private String modelVersion;

    private String experimentArm;

    @NotEmpty
    @Valid
    private List<ImpressionItemRequest> items;
}