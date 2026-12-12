package com.thread.loop.engine.ingestion.dto.request;

import java.util.List;

import jakarta.validation.constraints.NotEmpty;
import jakarta.validation.constraints.Size;
import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class EventBatchRequest {
    
    @NotEmpty
    @Size(max = 100)
    private List<EventRequest> eventRequests;
}
