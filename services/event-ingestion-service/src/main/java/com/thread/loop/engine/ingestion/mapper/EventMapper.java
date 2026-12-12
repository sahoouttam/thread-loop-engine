package com.thread.loop.engine.ingestion.mapper;

import java.time.Instant;
import java.util.List;
import java.util.Objects;

import org.springframework.stereotype.Component;

import com.thread.loop.engine.events.ImpressionItem;
import com.thread.loop.engine.events.ImpressionServed;
import com.thread.loop.engine.events.ProductViewed;
import com.thread.loop.engine.ingestion.dto.request.ImpressionItemRequest;
import com.thread.loop.engine.ingestion.dto.request.ImpressionServedRequest;
import com.thread.loop.engine.ingestion.dto.request.ProductViewedRequest;

@Component
public class EventMapper {

    public ProductViewed toProductViewed(ProductViewedRequest request, Instant receivedAt) {
        Objects.requireNonNull(request, "ProductViewedRequest must not be null");
        Objects.requireNonNull(receivedAt, "receivedAt must not be null");

        return ProductViewed.newBuilder()
                .setEventId(request.getEventId())
                .setEventType("PRODUCT_VIEWED")
                .setOccurredAt(request.getOccurredAt())
                .setReceivedAt(receivedAt)
                .setUserId(request.getUserId())
                .setAnonymousId(request.getAnonymousId())
                .setSessionId(request.getSessionId())
                .setSurface(request.getSurface())
                .setDevice(request.getDevice())
                .setRequestId(request.getRequestId()) // remove if requestId is not in ProductViewed.avsc
                .setItemId(request.getItemId())
                .setDwellMs(request.getDwellMs())
                .build();
    }

    public ImpressionServed toImpressionServed(ImpressionServedRequest request, Instant receivedAt) {
        Objects.requireNonNull(request, "ImpressionServedRequest must not be null");
        Objects.requireNonNull(receivedAt, "receivedAt must not be null");

        List<ImpressionItem> items = request.getItems() == null
                ? List.of()
                : request.getItems().stream()
                        .map(this::toImpressionItem)
                        .toList();

        return ImpressionServed.newBuilder()
                .setEventId(request.getEventId())
                .setEventType("IMPRESSION_SERVED")
                .setOccurredAt(request.getOccurredAt())
                .setReceivedAt(receivedAt)
                .setUserId(request.getUserId())
                .setAnonymousId(request.getAnonymousId())
                .setSessionId(request.getSessionId())
                .setSurface(request.getSurface())
                .setDevice(request.getDevice())
                .setRequestId(request.getRequestId())
                .setModelVersion(request.getModelVersion())
                .setExperimentArm(request.getExperimentArm())
                .setItems(items)
                .build();
    }

    private ImpressionItem toImpressionItem(ImpressionItemRequest item) {
        Objects.requireNonNull(item, "ImpressionItemRequest must not be null");

        return ImpressionItem.newBuilder()
                .setItemId(item.getItemId())
                .setPosition(item.getPosition())
                .build();
    }
}