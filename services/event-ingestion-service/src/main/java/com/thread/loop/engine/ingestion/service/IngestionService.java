package com.thread.loop.engine.ingestion.service;

import java.time.Instant;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.stream.Collectors;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Service;

import com.thread.loop.engine.events.ImpressionServed;
import com.thread.loop.engine.events.ProductViewed;
import com.thread.loop.engine.ingestion.dto.IndexedFuture;
import com.thread.loop.engine.ingestion.dto.request.EventBatchRequest;
import com.thread.loop.engine.ingestion.dto.request.EventRequest;
import com.thread.loop.engine.ingestion.dto.request.ImpressionServedRequest;
import com.thread.loop.engine.ingestion.dto.request.ProductViewedRequest;
import com.thread.loop.engine.ingestion.dto.response.IngestionResponse;
import com.thread.loop.engine.ingestion.dto.response.RejectedEvent;
import com.thread.loop.engine.ingestion.mapper.EventMapper;
import com.thread.loop.engine.ingestion.publisher.EventPublisher;

import jakarta.validation.ConstraintViolation;
import jakarta.validation.Validator;
import lombok.extern.slf4j.Slf4j;

@Slf4j
@Service
public class IngestionService {
    
    private static final long PUBLISH_TIMEOUT_SECONDS = 3;

    private final Validator validator;
    private final EventMapper eventMapper;
    private final EventPublisher eventPublisher;

    public IngestionService(Validator validator, EventMapper eventMapper, EventPublisher eventPublisher) {
        this.validator = validator;
        this.eventMapper = eventMapper;
        this.eventPublisher = eventPublisher;
    }

    public IngestionResponse ingestEvents(EventBatchRequest eventBatchRequest) {
        Instant receivedAt = Instant.now();
        List<EventRequest> eventRequests = eventBatchRequest.getEventRequests();
        List<RejectedEvent> rejectedEvents = new ArrayList<>();
        List<IndexedFuture> indexedFutures = new ArrayList<>();
        
        for (int i = 0; i < eventRequests.size(); i++) {
            EventRequest eventRequest = eventRequests.get(i);
            if (eventRequest == null) {
                rejectedEvents.add(new RejectedEvent(i, null, "event must not be null"));
            } else {
                Set<ConstraintViolation<EventRequest>> violations = validator.validate(eventRequest);
                if (!violations.isEmpty()) {
                    String reason = violations.stream()
                        .map(violation -> violation.getPropertyPath() + ": " + violation.getMessage())
                        .sorted()
                        .collect(Collectors.joining("; "));
                    rejectedEvents.add(new RejectedEvent(i, eventRequest.getEventId(), reason));
                } else {
                    try {
                        CompletableFuture<SendResult<String, SpecificRecord>> sendFuture = switch (eventRequest) {
                            case ProductViewedRequest request -> {
                                ProductViewed productViewed = eventMapper.toProductViewed(request, receivedAt);
                                yield eventPublisher.publish(productViewed);
                            }
                            case ImpressionServedRequest request -> {
                                ImpressionServed impressionServed = eventMapper.toImpressionServed(request, receivedAt);
                                yield eventPublisher.publish(impressionServed);
                            }
                            default -> CompletableFuture.failedFuture(
                                new IllegalArgumentException("unsupported event type: " + eventRequest.getClass().getSimpleName()));
                        };
                        indexedFutures.add(new IndexedFuture(i, eventRequest.getEventId(), sendFuture));
                    } catch (RuntimeException ex) {
                        rejectedEvents.add(new RejectedEvent(i, eventRequest.getEventId(), describe(ex)));
                    }
                }
            }
        }

        if (!indexedFutures.isEmpty()) {
            CompletableFuture<?>[] futuresArray = indexedFutures.stream()
                    .map(IndexedFuture::future)
                    .toArray(CompletableFuture[]::new);

            try {
                CompletableFuture.allOf(futuresArray)
                    .orTimeout(PUBLISH_TIMEOUT_SECONDS, TimeUnit.SECONDS)
                    .join();
            } catch (CompletionException ex) {
                Throwable cause = ex.getCause() != null ? ex.getCause() : ex;
                if (cause instanceof TimeoutException) {
                    for (IndexedFuture indexFuture : indexedFutures) {
                        if (!indexFuture.future().isDone()) {
                            log.warn("Publish timed out eventId={} index={}", indexFuture.eventId(), indexFuture.index());
                            rejectedEvents.add(new RejectedEvent(indexFuture.index(), indexFuture.eventId(), 
                                        "publish timed out after " + PUBLISH_TIMEOUT_SECONDS + "s"));
                        }
                    }
                }
            }

            for (IndexedFuture indexFuture : indexedFutures) {
                CompletableFuture<SendResult<String, SpecificRecord>> future = indexFuture.future();
                if (future.isCompletedExceptionally()) {
                    boolean alreadyRecorded = rejectedEvents.stream()
                        .anyMatch(rejectedEvent -> rejectedEvent.getIndex() == indexFuture.index());
                    if (!alreadyRecorded) {
                        String reason = extractFailureReason(future);
                        rejectedEvents.add(new RejectedEvent(indexFuture.index(), indexFuture.eventId(), reason));
                    }
                }
            }
        }

        rejectedEvents.sort(Comparator.comparingInt(RejectedEvent::getIndex));
        int total = eventRequests.size();
        int rejectedCount = rejectedEvents.size();
        int accepted = total - rejectedCount;
        return new IngestionResponse(total, accepted, rejectedCount, rejectedEvents);
    }

    private String extractFailureReason(CompletableFuture<?> future) {
        try {
            future.join();
            return "publish failed";
        } catch (CompletionException | CancellationException ex) {
            return describe(ex.getCause() != null ? ex.getCause() : ex);
        }
    }

    private String describe(Throwable t) {
        String message = t.getMessage();
        return (message == null || message.isBlank())
            ? t.getClass().getSimpleName()
            : t.getClass().getSimpleName() + ": " + message;
}
}
