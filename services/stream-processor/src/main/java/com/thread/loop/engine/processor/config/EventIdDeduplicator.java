package com.thread.loop.engine.processor.config;

import java.time.Duration;

import org.apache.kafka.streams.KeyValue;
import org.apache.kafka.streams.processor.PunctuationType;
import org.apache.kafka.streams.processor.api.Processor;
import org.apache.kafka.streams.processor.api.ProcessorContext;
import org.apache.kafka.streams.processor.api.Record;
import org.apache.kafka.streams.state.KeyValueIterator;
import org.apache.kafka.streams.state.KeyValueStore;

import com.thread.loop.engine.events.ProductViewed;

public class EventIdDeduplicator implements Processor<String, ProductViewed, String, ProductViewed> {

    private final String storeName;
    private final Duration ttl;

    private ProcessorContext<String, ProductViewed> context;
    private KeyValueStore<String, Long> dedupStore;

    public EventIdDeduplicator(String storeName, Duration ttl) {
        this.storeName = storeName;
        this.ttl = ttl;
    }

    @Override
    public void init(ProcessorContext<String, ProductViewed> context) {
        this.context = context;
        this.dedupStore = context.getStateStore(storeName);

        context.schedule(Duration.ofMinutes(5), PunctuationType.WALL_CLOCK_TIME, now -> {
            try (KeyValueIterator<String, Long> it = dedupStore.all()) {
                while (it.hasNext()) {
                    KeyValue<String, Long> entry = it.next();
                    if (now - entry.value > ttl.toMillis()) {
                        dedupStore.delete(entry.key);
                    }
                }
            }
        });
    }

    @Override
    public void process(Record<String, ProductViewed> record) {
        if (record.value() == null) {
            return; 
        }
        ProductViewed productViewed = record.value();
        if (productViewed == null || productViewed.getEventId() == null || productViewed.getEventId() == null) {
            return; 
        }

        String eventId = productViewed.getEventId();
        long nowMs = context.currentSystemTimeMs();
        Long firstSeenMs = dedupStore.get(eventId);
        if (firstSeenMs != null && (nowMs - firstSeenMs) <= ttl.toMillis()) {
            return; 
        }
        
        long timeStampToStore = nowMs > 0 ? nowMs : record.timestamp();
        dedupStore.put(eventId, timeStampToStore);
        context.forward(record);
    }

}
