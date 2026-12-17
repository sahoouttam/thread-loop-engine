package com.thread.loop.engine.processor.config;

import java.time.Duration;
import java.util.Collections;
import java.util.Map;

import org.apache.kafka.common.serialization.Serdes;
import org.apache.kafka.common.utils.Bytes;
import org.apache.kafka.streams.StreamsBuilder;
import org.apache.kafka.streams.kstream.Consumed;
import org.apache.kafka.streams.kstream.Grouped;
import org.apache.kafka.streams.kstream.KStream;
import org.apache.kafka.streams.kstream.Materialized;
import org.apache.kafka.streams.kstream.TimeWindows;
import org.apache.kafka.streams.kstream.Windowed;
import org.apache.kafka.streams.state.KeyValueStore;
import org.apache.kafka.streams.state.StoreBuilder;
import org.apache.kafka.streams.state.Stores;
import org.apache.kafka.streams.state.WindowStore;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.data.redis.core.StringRedisTemplate;

import com.thread.loop.engine.events.ProductViewed;

import io.confluent.kafka.serializers.AbstractKafkaSchemaSerDeConfig;
import io.confluent.kafka.streams.serdes.avro.SpecificAvroSerde;

@Configuration
public class TrendingTopology {
    
    private static final String DEDUP_STORE_NAME = "product-viewed-dedup-store";
    private static final Duration DEDUP_TTL = Duration.ofMinutes(30);

    @Value("${app.topics.product-viewed}")
    private String productViewedTopic;

    @Value("${app.trending.window-minutes}")
    private long windowMinutes;

    @Value("${app.trending.advance-minutes}")
    private long advanceMinutes;

    @Value("${app.schema-registry-url}")
    private String schemaRegistryUrl;

    @Bean
    public KStream<String, ProductViewed> trendingProductViewStream(StreamsBuilder streamsBuilder, StringRedisTemplate redisTemplate) {
        Duration windowSize = Duration.ofMinutes(windowMinutes);
        Duration windowAdvance = Duration.ofMinutes(advanceMinutes);

        SpecificAvroSerde<ProductViewed> productViewedSerde = specificAvroSerde(schemaRegistryUrl);
        StoreBuilder<KeyValueStore<String, Long>> dedupStoreBuilder = Stores.keyValueStoreBuilder(
            Stores.persistentKeyValueStore(DEDUP_STORE_NAME),
            Serdes.String(),
            Serdes.Long()
        ); 
        streamsBuilder.addStateStore(dedupStoreBuilder);

        KStream<String, ProductViewed> productViewedStream = streamsBuilder.stream(
            productViewedTopic, 
            Consumed.with(Serdes.String(), productViewedSerde));

        KStream<String, ProductViewed> dedupedStream = productViewedStream
            .filter((key, value) -> value != null && value.getEventId() != null && value.getItemId() != null)
            .process(() -> new EventIdDeduplicator(DEDUP_STORE_NAME, DEDUP_TTL), DEDUP_STORE_NAME);

        TimeWindows hoppingWindow = TimeWindows
            .ofSizeWithNoGrace(windowSize)
            .advanceBy(windowAdvance);

        dedupedStream
            .groupBy((key, value) -> value.getItemId(), 
                Grouped.with(Serdes.String(), productViewedSerde))
            .windowedBy(hoppingWindow)
            .count(Materialized.<String, Long, WindowStore<Bytes, byte[]>>as("trending-item-counts-store")
                              .withKeySerde(Serdes.String())
                              .withValueSerde(Serdes.Long()))
            .toStream()
            .foreach((windowedKey, count) -> writetoRedis(redisTemplate, windowedKey, count, windowSize));

        return dedupedStream;
    }

    private SpecificAvroSerde<ProductViewed> specificAvroSerde(String schemaRegistryUrl) {
        SpecificAvroSerde<ProductViewed> serde = new SpecificAvroSerde<>();
        Map<String, String> serdeConfig = Collections.singletonMap(
            AbstractKafkaSchemaSerDeConfig.SCHEMA_REGISTRY_URL_CONFIG, 
            schemaRegistryUrl
        ); 
        serde.configure(serdeConfig, false);
        return serde;
    }

    private void writetoRedis(StringRedisTemplate redisTemplate, Windowed<String> windowedKey, Long count, Duration windowSize) {
        if (windowedKey == null || windowedKey.key() == null || count == null) {
            return;
        }
        String itemId = windowedKey.key();
        long windowStartMs = windowedKey.window().start();
        String key = "trending:view:" + windowStartMs;
        redisTemplate.opsForZSet().add(key, itemId, count);
        redisTemplate.expire(key, windowSize.multipliedBy(2));
    }
}
