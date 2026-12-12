package com.thread.loop.engine.ingestion.config;

import org.springframework.boot.context.properties.ConfigurationProperties;
import org.springframework.validation.annotation.Validated;

import jakarta.validation.constraints.NotBlank;
import lombok.Getter;
import lombok.Setter;

@Getter
@Setter
@Validated
@ConfigurationProperties(prefix = "app.topics")
public class TopicProperties {
    
    @NotBlank
    private String productViewed;

    @NotBlank
    private String impressionServed;
}
