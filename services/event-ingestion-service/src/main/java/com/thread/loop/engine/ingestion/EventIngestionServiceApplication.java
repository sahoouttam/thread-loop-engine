package com.thread.loop.engine.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.boot.context.properties.ConfigurationPropertiesScan;

@SpringBootApplication
@ConfigurationPropertiesScan
public class EventIngestionServiceApplication {
    public static void main(String[] args) {
        SpringApplication.run(EventIngestionServiceApplication.class, args);
    }
}