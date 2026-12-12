package com.thread.loop.engine.ingestion.dto;

import java.util.concurrent.CompletableFuture;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.kafka.support.SendResult;

public record IndexedFuture(
        int index,
        String eventId,
        CompletableFuture<SendResult<String, SpecificRecord>> future
) {}
