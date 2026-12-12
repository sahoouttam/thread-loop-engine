package com.thread.loop.engine.ingestion.dto.response;

import java.util.List;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class IngestionResponse {
    
    private int total;

    private int accepted;
    
    private int rejectedCount;
    
    private List<RejectedEvent> rejectedEvents;
}
