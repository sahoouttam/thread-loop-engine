package com.thread.loop.engine.ingestion.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;

import com.thread.loop.engine.ingestion.dto.request.EventBatchRequest;
import com.thread.loop.engine.ingestion.dto.response.IngestionResponse;
import com.thread.loop.engine.ingestion.service.IngestionService;

import jakarta.validation.Valid;

@RestController
@RequestMapping("/v1/events")
public class EventController {

    private final IngestionService ingestionService;

    public EventController(IngestionService ingestionService) {
        this.ingestionService = ingestionService;
    }

    @PostMapping
    public ResponseEntity<IngestionResponse> ingest(@Valid @RequestBody EventBatchRequest request) {
        IngestionResponse response = ingestionService.ingestEvents(request);
        return ResponseEntity.accepted().body(response);
    }
}
