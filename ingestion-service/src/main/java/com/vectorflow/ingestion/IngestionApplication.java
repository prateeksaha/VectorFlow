package com.vectorflow.ingestion;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.annotation.EnableKafkaStreams;
import org.springframework.scheduling.annotation.EnableAsync;

/**
 * Entry-point for the VectorFlow Ingestion Service.
 *
 * <p>Key capabilities enabled here:
 * <ul>
 *   <li>{@code @EnableKafka}        – activates {@code @KafkaListener} consumers.</li>
 *   <li>{@code @EnableKafkaStreams} – activates the Kafka Streams re-indexing topology.</li>
 *   <li>{@code @EnableAsync}        – allows virtual-thread-backed {@code @Async} embedding calls.</li>
 * </ul>
 *
 * <p>Virtual threads are enabled globally via
 * {@code spring.threads.virtual.enabled=true} in {@code application.yml},
 * so every Kafka listener and HTTP request runs on a lightweight virtual thread
 * rather than a platform thread — no executor tuning required.
 */
@SpringBootApplication
@EnableKafka
@EnableKafkaStreams
@EnableAsync
public class IngestionApplication {

    public static void main(String[] args) {
        SpringApplication.run(IngestionApplication.class, args);
    }
}
