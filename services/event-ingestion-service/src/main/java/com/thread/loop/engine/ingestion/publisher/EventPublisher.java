package com.thread.loop.engine.ingestion.publisher;

import java.util.concurrent.CompletableFuture;

import org.apache.avro.specific.SpecificRecord;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;

import com.thread.loop.engine.events.ImpressionServed;
import com.thread.loop.engine.events.ProductViewed;
import com.thread.loop.engine.ingestion.config.TopicProperties;

import lombok.extern.slf4j.Slf4j;

@Slf4j
@Component
public class EventPublisher {
    
    private final KafkaTemplate<String, SpecificRecord> kafkaTemplate;
    private final TopicProperties topics;


    public EventPublisher(KafkaTemplate<String, SpecificRecord> kafkaTemplate, TopicProperties topics) {
        this.kafkaTemplate = kafkaTemplate;
        this.topics = topics;
    }

    public CompletableFuture<SendResult<String, SpecificRecord>> publish(ProductViewed event) { 
        return send(topics.getProductViewed(), 
                    partitionKey(event.getUserId(), event.getAnonymousId()), 
                    event, 
                    event.getEventId());
    }

    public CompletableFuture<SendResult<String, SpecificRecord>> publish(ImpressionServed event) {  
        return send(topics.getImpressionServed(), 
                    partitionKey(event.getUserId(), event.getAnonymousId()), 
                    event,
                    event.getEventId());
    }


    private CompletableFuture<SendResult<String, SpecificRecord>> send(String topic, String key, SpecificRecord value, String eventId) { 
        return kafkaTemplate.send(topic, key, value)
                .whenComplete((result, ex) -> {
                    if (ex != null) {
                        log.error("Failed to publish eventId={} topic={}", eventId, topic, ex);
                    }
                });
    }

    private static String partitionKey(String userId, String anonymousId) {
        return (userId != null && !userId.isBlank()) ? userId : anonymousId;
    }

}