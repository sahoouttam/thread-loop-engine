package com.thread.loop.engine.ingestion.service;

import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.CompletableFuture;

import org.junit.jupiter.api.Test;

import com.thread.loop.engine.events.ImpressionServed;
import com.thread.loop.engine.events.ProductViewed;
import com.thread.loop.engine.ingestion.dto.request.EventBatchRequest;
import com.thread.loop.engine.ingestion.dto.request.EventRequest;
import com.thread.loop.engine.ingestion.dto.request.ImpressionItemRequest;
import com.thread.loop.engine.ingestion.dto.request.ImpressionServedRequest;
import com.thread.loop.engine.ingestion.dto.request.ProductViewedRequest;
import com.thread.loop.engine.ingestion.dto.response.IngestionResponse;
import com.thread.loop.engine.ingestion.dto.response.RejectedEvent;
import com.thread.loop.engine.ingestion.mapper.EventMapper;
import com.thread.loop.engine.ingestion.publisher.EventPublisher;

import jakarta.validation.Validation;
import jakarta.validation.Validator;

class IngestionServiceTest {

    private final Validator validator =
        Validation.buildDefaultValidatorFactory().getValidator();
    private final EventPublisher publisher = mock(EventPublisher.class);
    private final IngestionService service =
        new IngestionService(validator, new EventMapper(), publisher);

    private ProductViewedRequest validProductViewedRequest(String eventId) {
        ProductViewedRequest request = new ProductViewedRequest();
        request.setEventId(eventId);
        request.setOccurredAt(Instant.parse("2026-12-12T10:00:00Z"));
        request.setUserId("user-1");
        request.setAnonymousId("anon-1");
        request.setSessionId("sess-1");
        request.setSurface("web");
        request.setDevice("desktop-chrome");
        request.setRequestId("req-1");
        request.setItemId("item-1");
        request.setDwellMs(1500L);
        return request;
    }

    private ImpressionServedRequest validImpressionServedRequest(String eventId) {
        ImpressionItemRequest item = new ImpressionItemRequest();
        item.setItemId("item-10");
        item.setPosition(0);

        ImpressionServedRequest request = new ImpressionServedRequest();
        request.setEventId(eventId);
        request.setOccurredAt(Instant.parse("2026-12-12T10:00:00Z"));
        request.setUserId("user-2");
        request.setAnonymousId("anon-2");
        request.setSessionId("sess-2");
        request.setSurface("ios");
        request.setDevice("iphone-16");
        request.setRequestId("req-2");
        request.setModelVersion("ranker-v3");
        request.setExperimentArm("treatment-a");
        request.setItems(List.of(item));
        return request;
    }

    private EventBatchRequest batchOf(EventRequest... events) {
        return new EventBatchRequest(Arrays.asList(events));
    }

    @Test
    void acceptsAllValidProductViewedEvents() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenReturn(CompletableFuture.completedFuture(null));

        EventBatchRequest batch = batchOf(
            validProductViewedRequest("evt-1"),
            validProductViewedRequest("evt-2")
        );

        IngestionResponse response = service.ingestEvents(batch);

        assertThat(response.getTotal()).isEqualTo(2);
        assertThat(response.getAccepted()).isEqualTo(2);
        assertThat(response.getRejectedCount()).isEqualTo(0);
        assertThat(response.getRejectedEvents()).isEmpty();
        verify(publisher, times(2)).publish(any(ProductViewed.class));
    }

    @Test
    void rejectsInvalidEventWithBlankSessionIdAndNegativeDwellMsInMixedBatch() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenReturn(CompletableFuture.completedFuture(null));

        ProductViewedRequest invalid = validProductViewedRequest("evt-bad");
        invalid.setSessionId("   ");
        invalid.setDwellMs(-25L);

        IngestionResponse response = service.ingestEvents(
            batchOf(validProductViewedRequest("evt-good"), invalid)
        );

        assertThat(response.getTotal()).isEqualTo(2);
        assertThat(response.getAccepted()).isEqualTo(1);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents()).hasSize(1);

        RejectedEvent rejection = response.getRejectedEvents().get(0);
        assertThat(rejection.getIndex()).isEqualTo(1);
        assertThat(rejection.getEventId()).isEqualTo("evt-bad");
        assertThat(rejection.getReason()).contains("sessionId").contains("dwellMs");
        verify(publisher, times(1)).publish(any(ProductViewed.class));
    }

    @Test
    void rejectsEventWithEventIdAndErrorMessageWhenPublishFails() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenReturn(CompletableFuture.failedFuture(new RuntimeException("boom")));

        IngestionResponse response = service.ingestEvents(
            batchOf(validProductViewedRequest("evt-fail-1"))
        );

        assertThat(response.getTotal()).isEqualTo(1);
        assertThat(response.getAccepted()).isEqualTo(0);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .singleElement()
            .satisfies(rejection -> {
                assertThat(rejection.getIndex()).isEqualTo(0);
                assertThat(rejection.getEventId()).isEqualTo("evt-fail-1");
                assertThat(rejection.getReason()).contains("boom");
            });
    }

    @Test
    void rejectsEventWithTimeoutReasonAndEventIdWhenPublishNeverCompletes() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenReturn(new CompletableFuture<>());

        IngestionResponse response = service.ingestEvents(
            batchOf(validProductViewedRequest("evt-timeout-1"))
        );

        assertThat(response.getTotal()).isEqualTo(1);
        assertThat(response.getAccepted()).isEqualTo(0);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .singleElement()
            .satisfies(rejection -> {
                assertThat(rejection.getIndex()).isEqualTo(0);
                assertThat(rejection.getEventId()).isEqualTo("evt-timeout-1");
                assertThat(rejection.getReason()).containsIgnoringCase("timed out");
            });
    }

    @Test
    void rejectsNullEventElementWhileAcceptingSurroundingValidEvents() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenReturn(CompletableFuture.completedFuture(null));

        IngestionResponse response = service.ingestEvents(
            batchOf(validProductViewedRequest("evt-0"), null, validProductViewedRequest("evt-2"))
        );

        assertThat(response.getTotal()).isEqualTo(3);
        assertThat(response.getAccepted()).isEqualTo(2);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .extracting(RejectedEvent::getIndex)
            .containsExactly(1);
    }

    @Test
    void rejectsOnlyEventThatThrowsSynchronouslyDuringPublish() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenAnswer(invocation -> {
                ProductViewed avro = invocation.getArgument(0);
                if ("evt-throw".equals(avro.getEventId())) {
                    throw new IllegalStateException("boom-sync");
                }
                return CompletableFuture.completedFuture(null);
            });

        IngestionResponse response = service.ingestEvents(
            batchOf(
                validProductViewedRequest("evt-ok"),
                validProductViewedRequest("evt-throw")
            )
        );

        assertThat(response.getTotal()).isEqualTo(2);
        assertThat(response.getAccepted()).isEqualTo(1);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .singleElement()
            .satisfies(rejection -> {
                assertThat(rejection.getIndex()).isEqualTo(1);
                assertThat(rejection.getEventId()).isEqualTo("evt-throw");
                assertThat(rejection.getReason()).contains("boom-sync");
            });
    }

    @Test
    void rejectsUnsupportedEventTypeWithEventIdAndReason() {
        EventRequest unsupportedEvent = new EventRequest() {
            @Override
            public String getEventId() {
                return "evt-unsupported";
            }

            @Override
            public Instant getOccurredAt() {
                return Instant.parse("2026-12-12T10:00:00Z");
            }

            @Override
            public String getUserId() {
                return "user-9";
            }

            @Override
            public String getAnonymousId() {
                return "anon-9";
            }

            @Override
            public String getSessionId() {
                return "sess-9";
            }

            @Override
            public String getSurface() {
                return "web";
            }

            @Override
            public String getDevice() {
                return "desktop-chrome";
            }
        };

        IngestionResponse response = service.ingestEvents(batchOf(unsupportedEvent));

        assertThat(response.getTotal()).isEqualTo(1);
        assertThat(response.getAccepted()).isEqualTo(0);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .singleElement()
            .satisfies(rejection -> {
                assertThat(rejection.getIndex()).isEqualTo(0);
                assertThat(rejection.getEventId()).isEqualTo("evt-unsupported");
                assertThat(rejection.getReason()).containsIgnoringCase("Unsupported event type");
            });
    }

    @Test
    void acceptsValidImpressionServedAndRejectsImpressionWithEmptyItems() {
        when(publisher.publish(any(ImpressionServed.class)))
            .thenReturn(CompletableFuture.completedFuture(null));

        ImpressionServedRequest emptyItems = validImpressionServedRequest("imp-empty");
        emptyItems.setItems(List.of());

        IngestionResponse response = service.ingestEvents(
            batchOf(validImpressionServedRequest("imp-valid"), emptyItems)
        );

        assertThat(response.getTotal()).isEqualTo(2);
        assertThat(response.getAccepted()).isEqualTo(1);
        assertThat(response.getRejectedCount()).isEqualTo(1);
        assertThat(response.getRejectedEvents())
            .singleElement()
            .satisfies(rejection -> {
                assertThat(rejection.getIndex()).isEqualTo(1);
                assertThat(rejection.getEventId()).isEqualTo("imp-empty");
                assertThat(rejection.getReason()).contains("items");
            });
        verify(publisher, times(1)).publish(any(ImpressionServed.class));
    }

    @Test
    void returnsRejectionsSortedByIndexAcrossValidationAndPublishFailures() {
        when(publisher.publish(any(ProductViewed.class)))
            .thenAnswer(invocation -> {
                ProductViewed avro = invocation.getArgument(0);
                if ("evt-1".equals(avro.getEventId())) {
                    return CompletableFuture.failedFuture(new RuntimeException("publish-boom"));
                }
                return CompletableFuture.completedFuture(null);
            });

        ProductViewedRequest invalidAtIndex3 = validProductViewedRequest("evt-3");
        invalidAtIndex3.setSessionId(" ");

        IngestionResponse response = service.ingestEvents(
            batchOf(
                validProductViewedRequest("evt-0"),
                validProductViewedRequest("evt-1"),
                validProductViewedRequest("evt-2"),
                invalidAtIndex3
            )
        );

        assertThat(response.getTotal()).isEqualTo(4);
        assertThat(response.getAccepted()).isEqualTo(2);
        assertThat(response.getRejectedCount()).isEqualTo(2);
        assertThat(response.getRejectedEvents())
            .extracting(RejectedEvent::getIndex)
            .containsExactly(1, 3);
    }
}