package com.thread.loop.engine.ingestion.dto.request;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.PositiveOrZero;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class ImpressionItemRequest {

    @NotBlank
    private String itemId;

    @PositiveOrZero
    private int position;
}