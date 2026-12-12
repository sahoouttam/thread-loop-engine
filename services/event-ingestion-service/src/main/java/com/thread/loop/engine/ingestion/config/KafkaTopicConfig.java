package com.thread.loop.engine.ingestion.config;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.TopicBuilder;

@Configuration
public class KafkaTopicConfig {
    
    @Bean
    public NewTopic productViewedTopic(TopicProperties topics) {
        return TopicBuilder.name(topics.getProductViewed())
                .partitions(3)
                .replicas(1)
                .build();
    }

    @Bean
    public NewTopic impressionServedTopic(TopicProperties topics) {
        return TopicBuilder.name(topics.getImpressionServed())
            .partitions(3)
            .replicas(1)
            .build();
    }
}
