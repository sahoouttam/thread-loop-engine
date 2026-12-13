package com.thread.loop.engine.ingestion.mapper;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assertions.tuple;

import java.time.Instant;
import java.util.List;

import org.junit.jupiter.api.Test;

import com.thread.loop.engine.events.ImpressionItem;
import com.thread.loop.engine.events.ImpressionServed;
import com.thread.loop.engine.events.ProductViewed;
import com.thread.loop.engine.ingestion.dto.request.ImpressionItemRequest;
import com.thread.loop.engine.ingestion.dto.request.ImpressionServedRequest;
import com.thread.loop.engine.ingestion.dto.request.ProductViewedRequest;

class EventMapperTest {

    private static final Instant FIXED_RECEIVED_AT = Instant.parse("2026-12-12T10:15:30Z");
    private static final Instant OCCURRED_AT = Instant.parse("2026-12-12T10:15:00Z");

    private final EventMapper mapper = new EventMapper();

    @Test
    void mapsProductViewedWithAllFieldsAndServerTimestamp() {
        ProductViewedRequest request = new ProductViewedRequest();
        request.setEventId("pv-100");
        request.setOccurredAt(OCCURRED_AT);
        request.setUserId("user-42");
        request.setAnonymousId("anon-42");
        request.setSessionId("sess-42");
        request.setSurface("android");
        request.setDevice("pixel-9");
        request.setRequestId("req-99");
        request.setItemId("sku-777");
        request.setDwellMs(4200L);

        ProductViewed avro = mapper.toProductViewed(request, FIXED_RECEIVED_AT);

        assertThat(avro.getEventId()).isEqualTo("pv-100");
        assertThat(avro.getEventType()).isEqualTo("PRODUCT_VIEWED");
        assertThat(avro.getOccurredAt()).isEqualTo(OCCURRED_AT);
        assertThat(avro.getReceivedAt()).isEqualTo(FIXED_RECEIVED_AT);
        assertThat(avro.getUserId()).isEqualTo("user-42");
        assertThat(avro.getAnonymousId()).isEqualTo("anon-42");
        assertThat(avro.getSessionId()).isEqualTo("sess-42");
        assertThat(avro.getSurface()).isEqualTo("android");
        assertThat(avro.getDevice()).isEqualTo("pixel-9");
        assertThat(avro.getRequestId()).isEqualTo("req-99");
        assertThat(avro.getItemId()).isEqualTo("sku-777");
        assertThat(avro.getDwellMs()).isEqualTo(4200L);
    }

    @Test
    void mapsImpressionServedAndImpressionItemsDeterministically() {
        ImpressionItemRequest first = new ImpressionItemRequest();
        first.setItemId("item-a");
        first.setPosition(0);

        ImpressionItemRequest second = new ImpressionItemRequest();
        second.setItemId("item-b");
        second.setPosition(1);

        ImpressionServedRequest request = new ImpressionServedRequest();
        request.setEventId("imp-200");
        request.setOccurredAt(OCCURRED_AT);
        request.setUserId(null);
        request.setAnonymousId("anon-88");
        request.setSessionId("sess-88");
        request.setSurface("web");
        request.setDevice("safari-mac");
        request.setRequestId("req-88");
        request.setModelVersion("model-1.2.0");
        request.setExperimentArm("control");
        request.setItems(List.of(first, second));

        ImpressionServed avro = mapper.toImpressionServed(request, FIXED_RECEIVED_AT);

        assertThat(avro.getEventId()).isEqualTo("imp-200");
        assertThat(avro.getEventType()).isEqualTo("IMPRESSION_SERVED");
        assertThat(avro.getOccurredAt()).isEqualTo(OCCURRED_AT);
        assertThat(avro.getReceivedAt()).isEqualTo(FIXED_RECEIVED_AT);
        assertThat(avro.getUserId()).isNull();
        assertThat(avro.getAnonymousId()).isEqualTo("anon-88");
        assertThat(avro.getSessionId()).isEqualTo("sess-88");
        assertThat(avro.getSurface()).isEqualTo("web");
        assertThat(avro.getDevice()).isEqualTo("safari-mac");
        assertThat(avro.getRequestId()).isEqualTo("req-88");
        assertThat(avro.getModelVersion()).isEqualTo("model-1.2.0");
        assertThat(avro.getExperimentArm()).isEqualTo("control");
        assertThat(avro.getItems())
            .extracting(ImpressionItem::getItemId, ImpressionItem::getPosition)
            .containsExactly(tuple("item-a", 0), tuple("item-b", 1));
    }

    @Test
    void mapsNullImpressionItemsToEmptyList() {
        ImpressionServedRequest request = new ImpressionServedRequest();
        request.setEventId("imp-null-items");
        request.setOccurredAt(OCCURRED_AT);
        request.setUserId("user-1");
        request.setAnonymousId("anon-1");
        request.setSessionId("sess-1");
        request.setSurface("ios");
        request.setDevice("iphone-16");
        request.setRequestId("req-1");
        request.setModelVersion("model-1.2.0");
        request.setExperimentArm(null);
        request.setItems(null);

        ImpressionServed avro = mapper.toImpressionServed(request, FIXED_RECEIVED_AT);

        assertThat(avro.getItems()).isEmpty();
    }

    @Test
    void throwsNullPointerExceptionWhenRequestOrReceivedAtIsNull() {
        ProductViewedRequest validRequest = new ProductViewedRequest();
        validRequest.setEventId("pv-1");
        validRequest.setOccurredAt(OCCURRED_AT);
        validRequest.setAnonymousId("anon-1");
        validRequest.setSessionId("sess-1");
        validRequest.setSurface("web");
        validRequest.setDevice("chrome");
        validRequest.setItemId("item-1");

        assertThatThrownBy(() -> mapper.toProductViewed((ProductViewedRequest) null, FIXED_RECEIVED_AT))
            .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> mapper.toProductViewed(validRequest, null))
            .isInstanceOf(NullPointerException.class);
        assertThatThrownBy(() -> mapper.toImpressionServed((ImpressionServedRequest) null, FIXED_RECEIVED_AT))
            .isInstanceOf(NullPointerException.class);
    }
}