package com.thread.loop.engine.ingestion.dto.response;

import lombok.AllArgsConstructor;
import lombok.Getter;
import lombok.NoArgsConstructor;
import lombok.Setter;

@Getter
@Setter
@NoArgsConstructor
@AllArgsConstructor
public class RejectedEvent {
    
    private int index;

    private String eventId;

    private String reason;
}
